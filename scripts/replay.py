import os
import psycopg
from producer.send import send
from scripts.check import check

with psycopg.connect(os.environ['PG_DSN']) as pg:
    baseline=pg.execute('SELECT processed FROM ingest_progress WHERE singleton').fetchone()[0]
count=send()
check(baseline+count)
print('OK: repeated Kafka messages fully applied without duplicate sales')
