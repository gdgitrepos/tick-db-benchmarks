"""Join a set's daily CSVs into SET/trades.csv while freeing disk: after a day is appended, its own file is cut down
to the header and its first --keep-rows rows (enough for the reload check). The first day is kept whole (the
arrival-rate test replays it). For machines whose disk cannot hold the daily files and the joined file together.

Run it only after the reference answers have been computed: they are read from the whole daily files.
Each day's SHA-256 is checked against the set manifest while it is read. Not restartable: a second start is refused.

Usage (inside tickbench-client:1):  python concat_trim.py --dir DIR --set NAME --keep-rows 5000000
"""

import argparse
import hashlib
import json
import os
import sys
import time
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--dir", required=True, type=Path)
p.add_argument("--set", required=True)
p.add_argument("--keep-rows", required=True, type=int)
a = p.parse_args()

mpath = a.dir / a.set / "manifest.json"
m = json.loads(mpath.read_text(encoding="utf-8"))
assert "file" not in m["csv"], "the set already has a joined file"
part = a.dir / a.set / "trades.csv.part"
t0, total, size = time.time(), hashlib.sha256(), 0
with open(part, "xb") as dst:                                   # refuses a second start
    for i, f in enumerate(m["csv"]["files"]):
        path, day_hash = a.dir / f["file"], hashlib.sha256()
        with open(path, "rb") as src:
            header = src.readline()
            day_hash.update(header)
            if i == 0:
                dst.write(header)
                total.update(header)
                size += len(header)
            while block := src.read(1 << 24):
                day_hash.update(block)
                total.update(block)
                dst.write(block)
                size += len(block)
        assert day_hash.hexdigest() == f["sha256"], f"{path}: SHA-256 does not match the manifest"
        if i > 0:                                               # keep only the head of this day
            dst.flush()
            os.fsync(dst.fileno())
            tmp = path.with_suffix(".head")
            with open(path, "rb") as src, open(tmp, "wb") as head:
                for _ in range(a.keep_rows + 1):                # header + N rows
                    line = src.readline()
                    if not line:
                        break
                    head.write(line)
            os.replace(tmp, path)
            f["trimmed_to_rows"] = a.keep_rows
        print(f"{f['day']}: appended, {time.time() - t0:.0f} s", file=sys.stderr, flush=True)
os.replace(part, a.dir / a.set / "trades.csv")
m["csv"].update(file="trades.csv", bytes=size, sha256=total.hexdigest())
m["csv"]["note"] = (f"daily files after the first were cut to their first {a.keep_rows} rows once joined; "
                    "rows, bytes and sha256 under files describe them as generated")
mpath.write_text(json.dumps(m, indent=1) + "\n", encoding="utf-8")
print(json.dumps({"file": "trades.csv", "bytes": size, "sha256": total.hexdigest(), "seconds": round(time.time() - t0)}))
