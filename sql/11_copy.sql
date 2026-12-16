-- COPY backfill into an empty table. FILE is relative to the import root (/import = data/normalized).
COPY {{TABLE}} FROM '{{FILE}}' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' PARTITION BY DAY ON ERROR ABORT;
