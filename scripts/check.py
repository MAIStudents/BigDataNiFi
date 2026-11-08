import os
import time
from datetime import date
from decimal import Decimal

import psycopg
from psycopg.rows import dict_row
from confluent_kafka import Consumer, TopicPartition
from producer.data import events, DECIMAL_FIELDS, DATE_FIELDS
from scripts.reference import reports
from scripts.nifi_api import NiFi
from scripts.metabase import Metabase, DASHBOARDS
from scripts.wait_data import wait_data


def check(minimum=10000):
    wait_data(minimum)
    expected={}
    for event in events():
        for c in DECIMAL_FIELDS:
            if event[c] is not None:event[c]=Decimal(event[c])
        for c in DATE_FIELDS:
            if event[c] is not None:event[c]=date.fromisoformat(event[c])
        expected[event['source_id']]=event
    with psycopg.connect(os.environ['PG_DSN'],row_factory=dict_row) as pg:
        rows=pg.execute('SELECT * FROM sales').fetchall()
        assert len(rows)==len(expected)==10000
        for row in rows:
            assert row==expected[row['source_id']],row['source_id']
        assert sum(r['sale_quantity'] for r in rows)==54623
        assert sum(r['sale_total_price'] for r in rows)==Decimal('2529852.12')
        reference=reports(list(expected.values()))
        keys={'report_products':['product_name','product_category'],
              'report_quality':['product_name','product_category'],
              'report_customers':['customer_id'],'report_stores':['store_id'],
              'report_suppliers':['supplier_id'],'report_time':['year','month']}
        for name,values in reference.items():
            wanted={tuple(row[c] for c in keys[name]):row for row in values}
            actual=pg.execute('SELECT * FROM analytics.'+name).fetchall()
            assert len(actual)==len(wanted),(name,len(actual),len(wanted))
            seen=set()
            for row in actual:
                key=tuple(row[c] for c in keys[name])
                assert key not in seen,(name,key)
                seen.add(key)
                assert set(row)==set(wanted[key]),name
                for field,value in row.items():
                    target=wanted[key][field]
                    if isinstance(target,(Decimal,float,int)):
                        assert value is not None and abs(Decimal(str(value))-Decimal(str(target)))<Decimal('0.000001'),(name,key,field,value,target)
                    else:
                        assert value==target,(name,key,field,value,target)
            print(f'{name}: {len(actual)} rows; all fields match independent Python reference',flush=True)
    api=NiFi()
    group=api.group()
    processors=api.call('GET',f'/process-groups/{group}/processors')['processors']
    assert len(processors)==2
    assert all(p['component']['state']=='RUNNING' and p['component']['validationStatus']=='VALID' for p in processors)
    deadline=time.monotonic()+60
    while True:
        status=api.call('GET',f'/flow/process-groups/{group}/status')['processGroupStatus']['aggregateSnapshot']
        if status['flowFilesQueued']==0:break
        assert time.monotonic()<deadline,('NiFi queue not drained',status['flowFilesQueued'])
        time.sleep(2)
    consumer=Consumer({'bootstrap.servers':'kafka:9092','group.id':'nifi-sales-v1','enable.auto.commit':False})
    try:
        committed=consumer.committed([TopicPartition('sales',p) for p in range(3)],timeout=10)
        assert all(p.offset>=consumer.get_watermark_offsets(p,timeout=10)[1] for p in committed),'Kafka lag is not zero'
    finally:consumer.close()
    print('NiFi: 2 valid running processors, empty queues, Kafka lag=0',flush=True)
    mb=Metabase().login()
    cards=[c for c in mb.call('GET','/card') if c['name'].startswith('ЛР5 / ')]
    dashboards=[d for d in mb.call('GET','/dashboard') if d['name'].startswith('ЛР5 / ')]
    assert len(cards)==20 and len(dashboards)==6,(len(cards),len(dashboards))
    for title,questions in DASHBOARDS:
        dashboard=next(d for d in dashboards if d['name']=='ЛР5 / '+title)
        detail=mb.call('GET',f"/dashboard/{dashboard['id']}")
        assert len(detail['dashcards'])==len(questions),(title,len(detail['dashcards']))
    for card in cards:
        result=mb.call('POST',f"/card/{card['id']}/query",{'parameters':[],'ignore_cache':True})
        assert result['status']=='completed' and result['data']['rows'],(card['name'],result.get('error'))
        print(f"Metabase OK: {card['name']}",flush=True)
    print('OK: all raw fields, all six SQL reports, NiFi delivery, 6 dashboards and 20 executed Metabase questions')


if __name__=='__main__':
    check()
