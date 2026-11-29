"""Experiment A (Milestone 11): RPC vs REST vs RPC through the logical-name stub.
Needs a running cluster (python start_cluster.py)."""
import json
import statistics
import time
import urllib.request
from xmlrpc.client import dumps

import client
import common

cl = common.load_cluster()
edge = cl['workers']['edge']
rest_url = edge.rsplit(':', 1)[0] + ':' + str(common.port_of(edge) + 1000) + '/slice'
N = 300


def run(call):
    lat = []
    t0 = time.perf_counter()
    for i in range(N):
        s = time.perf_counter()
        call(i)
        lat.append((time.perf_counter() - s) * 1000)
    return lat, time.perf_counter() - t0


def report(name, lat, dur, nbytes):
    jitter = statistics.mean(abs(a - b) for a, b in zip(lat[1:], lat))
    p95 = sorted(lat)[int(0.95 * len(lat))]
    print('%-22s mean %6.2f ms  p95 %6.2f  jitter %5.2f  throughput %6.1f/s  bytes/call %d'
          % (name, statistics.mean(lat), p95, jitter, len(lat) / dur, nbytes))


rpc = common.proxy(edge)
l, d = run(lambda i: rpc.create_slice('rpc%d' % i, 'eMBB', 1, 200))
report('XML-RPC (direct)', l, d, len(dumps(('rpc0', 'eMBB', 1, 200), 'create_slice')))


def rest_call(i):
    body = json.dumps({'sid': 'rest%d' % i, 'type': 'eMBB', 'cpu': 1, 'mem': 200}).encode()
    req = urllib.request.Request(rest_url, data=body, headers={'Content-Type': 'application/json'})
    urllib.request.urlopen(req).read()


l, d = run(rest_call)
report('REST/JSON (direct)', l, d, len(json.dumps({'sid': 'rest0', 'type': 'eMBB', 'cpu': 1, 'mem': 200})))

common.proxy(cl['naming']).register('slice://bench', 'edge', 'core')
stub = client.Stub('slice://bench')
l, d = run(lambda i: stub.create_slice('stub%d' % i, 'eMBB', 1, 200))
report('XML-RPC via logical name', l, d, len(dumps(('stub0', 'eMBB', 1, 200), 'create_slice')))
print('The last row minus the first is the cost of transparency (one extra naming lookup per call).')
