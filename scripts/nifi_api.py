import os
import time
import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

SALES_GROUP_NAME = 'Kafka to PostgreSQL'


class NiFi:
    def __init__(self):
        self.base = os.environ.get('NIFI_API','https://nifi:8443/nifi-api')
        self.session = requests.Session()
        self.session.verify = False  # Dedicated local NiFi uses its generated self-signed certificate.
        response = self.session.post(self.base+'/access/token',data={
            'username':os.environ.get('NIFI_USER','admin'),
            'password':os.environ.get('NIFI_PASSWORD','NifiLab2026!')},timeout=30)
        response.raise_for_status()
        self.session.headers['Authorization'] = 'Bearer '+response.text

    def call(self, method, path, body=None):
        response = self.session.request(method,self.base+path,json=body,timeout=60)
        if not response.ok:
            raise RuntimeError(f'NiFi {method} {path}: {response.status_code}: {response.text[:1200]}')
        return response.json() if response.content else None

    def root(self):
        return self.call('GET','/flow/process-groups/root')['processGroupFlow']['id']

    def group(self, *, include_previous_name=False):
        flow = self.call('GET', '/flow/process-groups/' + self.root())['processGroupFlow']['flow']
        matches = []
        for group in flow.get('processGroups', []):
            name = group['component']['name']
            if name == SALES_GROUP_NAME or (
                include_previous_name and name.endswith(' — ' + SALES_GROUP_NAME)
            ):
                matches.append(group['id'])
        if len(matches) > 1:
            raise RuntimeError('Multiple sales process groups found in NiFi')
        return matches[0] if matches else None

    def export(self, group):
        response=self.session.get(self.base+'/process-groups/'+group+'/download',timeout=60)
        response.raise_for_status()
        return response.json()


def wait_until(predicate, message, timeout=180):
    deadline=time.monotonic()+timeout
    while not predicate():
        if time.monotonic()>deadline:
            raise RuntimeError(message)
        time.sleep(2)
