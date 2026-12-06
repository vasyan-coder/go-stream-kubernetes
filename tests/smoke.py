import json,urllib.request,urllib.error,datetime,time
base='http://127.0.0.1:18081'
def request(path,data=None):
    headers={'Content-Type':'application/json'}
    req=urllib.request.Request(base+path,data=json.dumps(data).encode() if data is not None else None,headers=headers)
    try:
        with urllib.request.urlopen(req,timeout=5) as r:return r.status,dict(r.headers),json.loads(r.read())
    except urllib.error.HTTPError as e:return e.code,dict(e.headers),e.read().decode()
for i in range(51):
    status,_,body=request('/metrics',{'device_id':'demo','timestamp':datetime.datetime.now(datetime.timezone.utc).isoformat(),'cpu':40+(i%5-2),'rps':400+10*(i%5-2)})
    assert status==201,(status,body)
print('POST /metrics: 51 normal events, HTTP',status)
status,_,body=request('/metrics',{'device_id':'demo','timestamp':datetime.datetime.now(datetime.timezone.utc).isoformat(),'cpu':90,'rps':900})
print('POST /metrics: anomalous event, HTTP',status)
print(json.dumps(body,ensure_ascii=False,indent=2))
assert body['assessment']['anomaly']['any']
for mode in ('0','1','1'):
    status,headers,body=request('/analyze?device_id=demo&cache='+mode)
    print('GET /analyze?device_id=demo&cache='+mode,'HTTP',status,'X-Cache:',headers.get('X-Cache'))
    print(json.dumps(body,ensure_ascii=False))
status,_,body=request('/metrics',{'timestamp':'invalid','cpu':120,'rps':-1})
print('Invalid event: HTTP',status,body)
assert status==400
