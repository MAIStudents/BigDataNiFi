import os
import requests


class Metabase:
    def __init__(self):
        self.base=os.environ.get('METABASE_API','http://metabase:3000/api')
        self.session=requests.Session()

    def call(self,method,path,body=None):
        response=self.session.request(method,self.base+path,json=body,timeout=180)
        if not response.ok:
            raise RuntimeError(f'Metabase {method} {path}: {response.status_code}: {response.text[:1200]}')
        return response.json() if response.content else None

    def login(self):
        email=os.environ.get('METABASE_EMAIL','student@example.com')
        password=os.environ.get('METABASE_PASSWORD','MetabaseLab2026!')
        response=self.session.post(self.base+'/session',json={'username':email,'password':password},timeout=30)
        if response.ok:
            result=response.json()
        else:
            properties=self.call('GET','/session/properties')
            token=properties.get('setup-token')
            if not token:
                raise RuntimeError(f'Metabase login failed: {response.status_code}')
            result=self.call('POST','/setup',{'token':token,
                'user':{'email':email,'password':password,'first_name':'Student','last_name':'MAI'},
                'prefs':{'site_name':'ЛР5 — зоомагазины','allow_tracking':False}})
        self.session.headers['X-Metabase-Session']=result['id']
        return self


# Each question uses a report view, not NiFi internals.
DASHBOARDS = [
 ('01 — Продукты',[
  ('Топ продуктов по количеству','bar',"SELECT product_name || ' / ' || product_category AS product,units FROM analytics.report_products WHERE sales_rank<=10 ORDER BY sales_rank",'product','units'),
  ('Выручка по категориям','bar','SELECT product_category,max(category_revenue) AS revenue FROM analytics.report_products GROUP BY product_category ORDER BY revenue DESC','product_category','revenue'),
  ('Рейтинг и отзывы продуктов','table','SELECT product_name,product_category,avg_rating,reviews FROM analytics.report_products ORDER BY product_name,product_category',None,None)]),
 ('02 — Клиенты',[
  ('Топ-10 клиентов по выручке','bar','SELECT customer_email,revenue FROM analytics.report_customers WHERE revenue_rank<=10 ORDER BY revenue_rank','customer_email','revenue'),
  ('Распределение клиентов по странам','table','SELECT customer_country,max(customers_in_country) AS customers FROM analytics.report_customers GROUP BY customer_country ORDER BY customers DESC,customer_country',None,None),
  ('Средний чек каждого клиента','table','SELECT customer_email,avg_check,sales FROM analytics.report_customers ORDER BY customer_email',None,None)]),
 ('03 — Время',[
  ('Выручка по месяцам','line','SELECT make_date(year,month,1) AS month,revenue FROM analytics.report_time ORDER BY year,month','month','revenue'),
  ('Выручка по годам','bar','SELECT year,max(year_revenue) AS revenue FROM analytics.report_time GROUP BY year ORDER BY year','year','revenue'),
  ('Сравнение периодов','table','SELECT year,month,revenue,previous_month_revenue,revenue_change,revenue_change_pct FROM analytics.report_time ORDER BY year,month',None,None),
  ('Средний заказ по месяцам','line','SELECT make_date(year,month,1) AS month,avg_order FROM analytics.report_time ORDER BY year,month','month','avg_order')]),
 ('04 — Магазины',[
  ('Топ-5 магазинов по выручке','bar',"SELECT store_name || ' / ' || store_id AS store,revenue FROM analytics.report_stores WHERE revenue_rank<=5 ORDER BY revenue_rank",'store','revenue'),
  ('Продажи по городам и странам','table','SELECT store_country,store_city,sum(sales) AS sales,sum(revenue) AS revenue FROM analytics.report_stores GROUP BY store_country,store_city ORDER BY revenue DESC',None,None),
  ('Средний чек каждого магазина','table','SELECT store_name,store_id,store_city,avg_check FROM analytics.report_stores ORDER BY store_id',None,None)]),
 ('05 — Поставщики',[
  ('Топ-5 поставщиков','bar',"SELECT supplier_name || ' / ' || supplier_id AS supplier,revenue FROM analytics.report_suppliers WHERE revenue_rank<=5 ORDER BY revenue_rank",'supplier','revenue'),
  ('Средняя цена товаров поставщика','table','SELECT supplier_name,supplier_id,avg_product_price FROM analytics.report_suppliers ORDER BY supplier_id',None,None),
  ('Продажи по странам поставщиков','bar','SELECT supplier_country,sum(revenue) AS revenue FROM analytics.report_suppliers GROUP BY supplier_country ORDER BY revenue DESC','supplier_country','revenue')]),
 ('06 — Качество',[
  ('Продукты от высшего рейтинга к низшему','bar',"SELECT product_name || ' / ' || product_category AS product,avg_rating FROM analytics.report_quality ORDER BY best_rating_rank",'product','avg_rating'),
  ('Корреляция рейтинга и количества продаж','table','SELECT product_name,product_category,rating_sales_correlation FROM analytics.report_quality ORDER BY product_name,product_category',None,None),
  ('Рейтинг и объём продаж','scatter','SELECT avg_rating,units,product_name,product_category FROM analytics.report_quality ORDER BY product_name,product_category','avg_rating','units'),
  ('Продукты с наибольшим числом отзывов','bar',"SELECT product_name || ' / ' || product_category AS product,reviews FROM analytics.report_quality WHERE reviews_rank<=10 ORDER BY reviews_rank",'product','reviews')])
]


def main():
    api=Metabase().login()
    databases=api.call('GET','/database')['data']
    database=next((d for d in databases if d['name']=='ЛР5 PostgreSQL'),None)
    if database is None:
        database=api.call('POST','/database',{'name':'ЛР5 PostgreSQL','engine':'postgres',
            'details':{'host':'postgres','port':5432,'dbname':'lab','user':'report_reader','password':'reports','ssl':False}})
    dbid=database['id']
    collections=api.call('GET','/collection')
    collection=next((c for c in collections if c['name']=='ЛР5 — Аналитика продаж'),None)
    if collection is None:
        collection=api.call('POST','/collection',{'name':'ЛР5 — Аналитика продаж','color':'#509EE3'})
    cards=api.call('GET','/card')
    dashboards=api.call('GET','/dashboard')
    for title,questions in DASHBOARDS:
        name='ЛР5 / '+title
        dashboard=next((d for d in dashboards if d['name']==name),None)
        if dashboard is None:
            dashboard=api.call('POST','/dashboard',{'name':name,'collection_id':collection['id']})
        layout=[]
        for i,(question,display,query,dimension,metric) in enumerate(questions):
            name='ЛР5 / '+question
            card=next((c for c in cards if c['name']==name),None)
            settings={}
            if dimension:
                settings={'graph.dimensions':[dimension],'graph.metrics':[metric]}
                if display=='scatter':
                    settings={'graph.dimensions':[dimension],'graph.metrics':[metric],
                              'scatter.bubble':None}
            payload={'name':name,'display':display,'collection_id':collection['id'],
                'visualization_settings':settings,'dataset_query':{
                'database':dbid,'type':'native','native':{'query':query,'template-tags':{}}}}
            if card is None:
                card=api.call('POST','/card',payload)
                cards.append(card)
            else:
                card=api.call('PUT','/card/'+str(card['id']),payload)
            layout.append({'id':-(i+1),'card_id':card['id'],'row':(i//2)*8,'col':(i%2)*12,
                           'size_x':12,'size_y':8,'parameter_mappings':[]})
        # v0.52 API replaces the dashboard layout in one request.
        api.call('PUT',f"/dashboard/{dashboard['id']}/cards",{'cards':layout})
        print(f"Dashboard: {title}; {len(questions)} questions; /dashboard/{dashboard['id']}",flush=True)
    print('Metabase ready: 6 dashboards, 20 questions')


if __name__=='__main__':
    main()
