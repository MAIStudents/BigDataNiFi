import json
from pathlib import Path
from scripts.nifi_api import NiFi, SALES_GROUP_NAME, wait_until


def main():
    api = NiFi()
    group = api.group(include_previous_name=True)
    if group is None:
        group = api.call('POST', '/process-groups/' + api.root() + '/process-groups', {
            'revision': {'version': 0},
            'component': {'name': SALES_GROUP_NAME, 'position': {'x': 100, 'y': 100}},
        })['id']
    else:
        path = '/process-groups/' + group
        entity = api.call('GET', path)
        if entity['component']['name'] != SALES_GROUP_NAME:
            api.call('PUT', path, {
                'revision': entity['revision'],
                'component': {'id': group, 'name': SALES_GROUP_NAME},
            })
    api.call('PUT','/flow/process-groups/'+group,{'id':group,'state':'STOPPED'})
    wait_until(lambda:all(p['component']['state']=='STOPPED' for p in api.call('GET',f'/process-groups/{group}/processors')['processors']),'Processors did not stop')
    services=api.call('GET','/flow/controller-service-types')['controllerServiceTypes']
    processors=api.call('GET','/flow/processor-types')['processorTypes']

    def create(kind,typename,name,x=0,y=0):
        listing=(api.call('GET',f'/flow/process-groups/{group}/controller-services')['controllerServices']
                 if kind=='controller-services' else api.call('GET',f'/process-groups/{group}/processors')['processors'])
        existing=next((e for e in listing if e['component']['name']==name),None)
        if existing:return existing['id']
        available=services if kind=='controller-services' else processors
        definition=next(d for d in available if d['type']==typename)
        component={'name':name,'type':typename,'bundle':definition['bundle']}
        if kind=='processors':component['position']={'x':x,'y':y}
        return api.call('POST',f'/process-groups/{group}/{kind}',{'revision':{'version':0},'component':component})['id']

    def configure(kind,identifier,properties,**extras):
        entity=api.call('GET',f'/{kind}/{identifier}')
        if kind=='controller-services' and entity['component']['state'] in ('ENABLED','ENABLING'):
            api.call('PUT',f'/{kind}/{identifier}/run-status',{'revision':entity['revision'],'state':'DISABLED'})
            wait_until(lambda:api.call('GET',f'/{kind}/{identifier}')['component']['state']=='DISABLED','Service did not disable')
            entity=api.call('GET',f'/{kind}/{identifier}')
        component=entity['component']
        descriptors=(component.get('descriptors') if kind=='controller-services' else component['config'].get('descriptors')) or {}
        configured={}
        for display,value in properties.items():
            key=next((key for key,d in descriptors.items() if d.get('displayName')==display or key==display),None)
            if key is None:raise RuntimeError(f'Unknown {kind} property {display}; available: '+str([(k,d.get('displayName')) for k,d in descriptors.items()]))
            configured[key]=value
        patch={'id':identifier}
        if kind=='controller-services':patch.update(properties=configured,**extras)
        else:patch['config']={'properties':configured,**extras}
        api.call('PUT',f'/{kind}/{identifier}',{'revision':entity['revision'],'component':patch})

    db=create('controller-services','org.apache.nifi.dbcp.DBCPConnectionPool','PostgreSQL lab')
    configure('controller-services',db,{
        'Database Connection URL':'jdbc:postgresql://postgres:5432/lab',
        'Database Driver Class Name':'org.postgresql.Driver',
        'Database Driver Location(s)':'/opt/nifi/drivers/postgresql.jar',
        'Database User':'lab','Password':'lab'})
    reader=create('controller-services','org.apache.nifi.json.JsonTreeReader','Sales JSON reader')
    configure('controller-services',reader,{'Schema Access Strategy':'schema-text-property',
        'Schema Text':Path('/app/sql/record-schema.avsc').read_text()})
    for identifier in [db,reader]:
        entity=api.call('GET','/controller-services/'+identifier)
        api.call('PUT','/controller-services/'+identifier+'/run-status',{'revision':entity['revision'],'state':'ENABLED'})
        wait_until(lambda:api.call('GET','/controller-services/'+identifier)['component']['state']=='ENABLED','Controller service did not enable')
    source=create('processors','org.apache.nifi.processors.kafka.pubsub.ConsumeKafka_2_6','Read sales JSON from Kafka',100,100)
    configure('processors',source,{'Kafka Brokers':'kafka:9092','Topic Name(s)':'sales',
        'Group ID':'nifi-sales-v1','auto.offset.reset':'earliest','Message Demarcator':'\n'},
        schedulingPeriod='0 sec',concurrentlySchedulableTaskCount=1)
    sink=create('processors','org.apache.nifi.processors.standard.PutDatabaseRecord','Upsert raw sales into PostgreSQL',550,100)
    configure('processors',sink,{'Record Reader':reader,'Database Connection Pooling Service':db,
        'Database Type':'PostgreSQL','Statement Type':'UPSERT','Table Name':'sales',
        'Schema Name':'public','Update Keys':'source_id','Translate Field Names':'false'},
        autoTerminatedRelationships=['success'],schedulingPeriod='0 sec',concurrentlySchedulableTaskCount=1)

    def connection(start,end,relationships,name):
        existing=api.call('GET',f'/process-groups/{group}/connections')['connections']
        if any(e['component'].get('name')==name for e in existing):return
        api.call('POST',f'/process-groups/{group}/connections',{'revision':{'version':0},'component':{
            'name':name,'source':{'id':start,'groupId':group,'type':'PROCESSOR'},
            'destination':{'id':end,'groupId':group,'type':'PROCESSOR'},
            'selectedRelationships':relationships,'backPressureObjectThreshold':10000,
            'backPressureDataSizeThreshold':'256 MB','flowFileExpiration':'0 sec'}})
    connection(source,sink,['success'],'JSON batches')
    relationships=api.call('GET','/processors/'+sink)['component']['relationships']
    errors=[r['name'] for r in relationships if r['name']!='success']
    connection(sink,sink,errors,'Retry failed records — retain data')
    for identifier in [source,sink]:
        def valid():
            c=api.call('GET','/processors/'+identifier)['component']
            if c.get('validationStatus')=='INVALID':
                raise RuntimeError(f"{c['name']}: {c.get('validationErrors')}")
            return c.get('validationStatus')=='VALID'
        wait_until(valid,'NiFi processor did not validate')
    api.call('PUT','/flow/process-groups/'+group,{'id':group,'state':'RUNNING'})
    export=api.export(group)
    Path('/artifacts/flow-definition.json').write_text(json.dumps(export,ensure_ascii=False,indent=2)+'\n')
    print('NiFi flow configured and running; native export: nifi/flow-definition.json')


if __name__=='__main__':
    main()
