import os
import time
import psycopg


def wait_data(minimum=10000,timeout=360):
    with psycopg.connect(os.environ['PG_DSN'],autocommit=True) as pg:
        deadline=time.monotonic()+timeout
        while True:
            rows=pg.execute('SELECT count(*) FROM sales').fetchone()[0]
            processed=pg.execute('SELECT processed FROM ingest_progress WHERE singleton').fetchone()[0]
            if rows==10000 and processed>=minimum:
                return
            if rows>10000 or time.monotonic()>deadline:
                raise AssertionError(f'NiFi incomplete: {rows} rows, {processed}/{minimum} processed')
            print(f'Waiting for NiFi: {rows}/10000 rows, {processed}/{minimum} writes',flush=True)
            time.sleep(3)
