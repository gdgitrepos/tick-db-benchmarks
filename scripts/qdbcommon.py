"""Shared helpers for the exploratory harnesses (run inside tickbench-client:1 on the tickbench network).

- sql(): one statement over HTTP /exec, returns the dataset rows.
- wait_applied(): wait until a WAL table has applied every committed transaction.
- verify_symbols(): compare a table (optionally a ts filter) with a manifest, per symbol, exactly.
- Sampler: background thread sampling allocated bytes on the QuestDB volume (mounted read-only at
  /qdbvol) by component, and the QuestDB JVM's resident memory (needs --pid container:<questdb>).
"""

import http.client
import json
import os
import threading
import time
import urllib.parse
from pathlib import Path

PORT = 9000


def sql(host, statement, timeout=3600):
    conn = http.client.HTTPConnection(host, PORT, timeout=timeout)
    try:
        conn.request("GET", "/exec?" + urllib.parse.urlencode({"query": statement}))
        result = json.loads(conn.getresponse().read())
    finally:
        conn.close()
    if "error" in result:
        raise RuntimeError(f"{result['error']} :: {statement[:200]}")
    return result.get("dataset", [])


def wait_applied(host, table, poll=0.02):
    while True:
        writer, sequencer, suspended = sql(
            host, f"SELECT writerTxn, sequencerTxn, suspended FROM wal_tables() WHERE name = '{table}'")[0]
        if suspended:
            raise RuntimeError(f"table {table} is suspended")
        if writer >= sequencer:
            return writer
        time.sleep(poll)


def verify_symbols(host, table, manifest, where=""):
    """Exact per-symbol check against a manifest dict. Returns (ok, details)."""
    last = "off_exchange_rows" if "off_exchange_rows" in next(iter(manifest["symbols"].values())) else "buyer_maker_true"
    flag = "exchange = 'D'" if last == "off_exchange_rows" else "is_buyer_maker"
    rows = sql(host, f"""
        SELECT symbol, count(), min(trade_id), max(trade_id), min(ts), max(ts), sum(qty),
               sum(cast(price AS DECIMAL(38,0)) * cast(qty AS DECIMAL(38,0))),
               sum(CASE WHEN {flag} THEN 1 ELSE 0 END)
        FROM {table} {where} ORDER BY symbol""")
    got = {r[0]: [r[1], r[2], r[3], r[4], r[5], str(r[6]), str(r[7]), r[8]] for r in rows}
    want = {s: [v["rows"], v["first_trade_id"], v["last_trade_id"], v["first_ts"], v["last_ts"],
                v["sum_qty"], v["sum_price_x_qty"], v[last]]
            for s, v in manifest["symbols"].items()}
    return got == want, {"got": got, "want": want} if got != want else {"symbols": sorted(got)}


def load_manifest(path):
    return json.loads(Path(path).read_text())


def java_pid():
    for p in Path("/proc").iterdir():
        if p.name.isdigit():
            try:
                if b"java" in (p / "cmdline").read_bytes().split(b"\0")[0]:
                    return p.name
            except OSError:
                pass
    return None


def rss_bytes(pid):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except OSError:
        return None
    return None


def volume_usage(root="/qdbvol"):
    """Allocated bytes (st_blocks*512, each inode once) by component.

    Components: db/<table>/wal (WAL segments), db/<table>/parts (partitions + table metadata),
    tmp (COPY staging), other (everything else on the volume)."""
    out, seen = {}, set()
    for dirpath, dirnames, filenames in os.walk(root):
        rel = os.path.relpath(dirpath, root).replace("\\", "/")
        parts = rel.split("/")
        if parts[0] == "db" and len(parts) >= 2:
            table = parts[1].split("~")[0]
            key = f"db/{table}/wal" if len(parts) >= 3 and parts[2].startswith("wal") else f"db/{table}/parts"
        elif parts[0] == "tmp":
            key = "tmp"
        else:
            key = "other"
        for name in filenames:
            try:
                st = os.lstat(os.path.join(dirpath, name))
            except OSError:
                continue
            if st.st_ino in seen:
                continue
            seen.add(st.st_ino)
            out[key] = out.get(key, 0) + st.st_blocks * 512
    out["total"] = sum(out.values())
    return out


class Sampler:
    """Samples volume usage and JVM RSS every `every` seconds into a list (and an optional jsonl file)."""

    def __init__(self, every=0.5, path=None):
        self.every, self.path, self.samples, self.marks = every, path, [], []
        self.t0 = time.perf_counter()
        self.pid = java_pid()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def mark(self, label):
        self.marks.append({"t": round(time.perf_counter() - self.t0, 3), "mark": label})

    def sample(self):
        s = {"t": round(time.perf_counter() - self.t0, 3), **volume_usage(), "rss": rss_bytes(self.pid)}
        self.samples.append(s)
        return s

    def _run(self):
        while not self._stop.is_set():
            self.sample()
            self._stop.wait(self.every)

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        self._thread.join()
        if self.path:
            with open(self.path, "w", encoding="utf-8") as f:
                for m in self.marks:
                    f.write(json.dumps(m) + "\n")
                for s in self.samples:
                    f.write(json.dumps(s) + "\n")

    def wait_stable(self, quiet_s, max_s, key="total"):
        """Block until `key` has not changed for quiet_s seconds (or max_s elapsed). Returns seconds waited."""
        start = time.perf_counter()
        last_val, last_change = None, time.perf_counter()
        while time.perf_counter() - start < max_s:
            time.sleep(self.every)
            if not self.samples:
                continue
            v = self.samples[-1].get(key)
            if v != last_val:
                last_val, last_change = v, time.perf_counter()
            elif time.perf_counter() - last_change >= quiet_s:
                break
        return round(time.perf_counter() - start, 1)

    def peak(self, key="total", since=0.0):
        vals = [s.get(key) or 0 for s in self.samples if s["t"] >= since]
        return max(vals) if vals else None
