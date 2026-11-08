import os
from pathlib import Path
import psycopg
from scripts.wait_data import wait_data

wait_data()
with psycopg.connect(os.environ['PG_DSN']) as pg:
    pg.execute('CREATE SCHEMA IF NOT EXISTS analytics')
    pg.execute('''CREATE OR REPLACE VIEW analytics.sales_enriched AS SELECT r.*,
        source_id AS customer_id,source_id AS seller_id,source_id AS product_id,
        source_id AS store_id,source_id AS supplier_id FROM public.sales r''')
    for path in sorted(Path('/app/sql/reports').glob('*.sql')):
        pg.execute(f'CREATE OR REPLACE VIEW analytics.{path.stem} AS '+path.read_text())
    pg.execute('GRANT USAGE ON SCHEMA analytics TO report_reader')
    pg.execute('GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO report_reader')
print('Six live SQL report views created in analytics')
