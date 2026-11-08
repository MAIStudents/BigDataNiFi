"""Independent report reference using Python aggregation, sorting and statistics."""
from collections import Counter, defaultdict
from decimal import Decimal
from statistics import correlation


def reports(events):
    output={}
    groups={name:defaultdict(list) for name in ['products','customers','time','stores','suppliers']}
    for e in events:
        groups['products'][e['product_name'],e['product_category']].append(e)
        groups['customers'][e['source_id']].append(e)
        groups['stores'][e['source_id']].append(e)
        groups['suppliers'][e['source_id']].append(e)
        groups['time'][e['sale_date'].year,e['sale_date'].month].append(e)
    def revenue(rows):return sum((e['sale_total_price'] for e in rows),Decimal(0))
    def average(rows,field):return sum((e[field] for e in rows),Decimal(0))/len(rows)
    def rank(rows,field,key):
        for i,row in enumerate(sorted(rows,key=key),1):row[field]=i
    products=[]
    quality=[]
    category=defaultdict(Decimal)
    for (name,kind),rows in groups['products'].items():
        base={'product_name':name,'product_category':kind,'sales':len(rows),
              'units':sum(e['sale_quantity'] for e in rows),'revenue':revenue(rows),
              'avg_rating':average(rows,'product_rating'),'reviews':sum(e['product_reviews'] for e in rows)}
        products.append(dict(base))
        category[kind]+=base['revenue']
        quality.append({**base,'min_rating':min(e['product_rating'] for e in rows),
                        'max_rating':max(e['product_rating'] for e in rows),
                        'rating_sales_correlation':correlation([float(e['product_rating']) for e in rows],
                                                              [float(e['sale_quantity']) for e in rows])})
    for r in products:r['category_revenue']=category[r['product_category']]
    rank(products,'sales_rank',lambda r:(-r['units'],r['product_name'],r['product_category']))
    rank(quality,'best_rating_rank',lambda r:(-r['avg_rating'],r['product_name'],r['product_category']))
    rank(quality,'worst_rating_rank',lambda r:(r['avg_rating'],r['product_name'],r['product_category']))
    rank(quality,'reviews_rank',lambda r:(-r['reviews'],r['product_name'],r['product_category']))
    output['report_products']=products
    output['report_quality']=quality
    customers=[]
    countries=Counter(rows[0]['customer_country'] for rows in groups['customers'].values())
    for key,rows in groups['customers'].items():
        e=rows[0]
        customers.append({'customer_id':key,'customer_email':e['customer_email'],'customer_country':e['customer_country'],
                          'sales':len(rows),'revenue':revenue(rows),'avg_check':average(rows,'sale_total_price'),
                          'customers_in_country':countries[e['customer_country']]})
    rank(customers,'revenue_rank',lambda r:(-r['revenue'],r['customer_id']))
    output['report_customers']=customers
    times=[]
    years=defaultdict(Decimal)
    for (year,month),rows in sorted(groups['time'].items()):
        row={'year':year,'month':month,'sales':len(rows),'units':sum(e['sale_quantity'] for e in rows),
             'revenue':revenue(rows),'avg_order':average(rows,'sale_total_price')}
        times.append(row)
        years[year]+=row['revenue']
    previous=None
    for r in times:
        r['year_revenue']=years[r['year']]
        r['previous_month_revenue']=previous
        r['revenue_change']=None if previous is None else r['revenue']-previous
        r['revenue_change_pct']=None if previous is None else Decimal(100)*(r['revenue']-previous)/previous
        previous=r['revenue']
    output['report_time']=times
    stores=[]
    store_countries=defaultdict(Decimal)
    cities=defaultdict(Decimal)
    for key,rows in groups['stores'].items():
        e=rows[0]
        row={'store_id':key,'store_name':e['store_name'],'store_city':e['store_city'],'store_country':e['store_country'],
             'sales':len(rows),'revenue':revenue(rows),'avg_check':average(rows,'sale_total_price')}
        stores.append(row)
        store_countries[e['store_country']]+=row['revenue']
        cities[e['store_country'],e['store_city']]+=row['revenue']
    for r in stores:
        r['country_revenue']=store_countries[r['store_country']]
        r['city_revenue']=cities[r['store_country'],r['store_city']]
    rank(stores,'revenue_rank',lambda r:(-r['revenue'],r['store_id']))
    output['report_stores']=stores
    suppliers=[]
    supplier_countries=defaultdict(Decimal)
    for key,rows in groups['suppliers'].items():
        e=rows[0]
        row={'supplier_id':key,'supplier_name':e['supplier_name'],'supplier_country':e['supplier_country'],
             'sales':len(rows),'revenue':revenue(rows),'avg_product_price':average(rows,'product_price')}
        suppliers.append(row)
        supplier_countries[e['supplier_country']]+=row['revenue']
    for r in suppliers:r['country_revenue']=supplier_countries[r['supplier_country']]
    rank(suppliers,'revenue_rank',lambda r:(-r['revenue'],r['supplier_id']))
    output['report_suppliers']=suppliers
    return output
