"""Experiment A (Milestone 11), corrected: RPC vs REST vs RPC through a logical name.

Fixes over the first version: every method is warmed up first, the three methods run in
rotating order for three rounds (so no method always goes first), and the MEDIAN round is
reported. Needs a running cluster (python start_cluster.py)."""
import itertools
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
rpc = common.proxy(edge)
common.proxy(cl['naming']).register('slice://bench', 'edge', 'core')
stub = client.Stub('slice://bench')
ids = itertools.count()


def sid(prefix):
    return prefix + str(next(ids))      # a fresh slice id every call, so each call really creates


def c_rpc():
    rpc.create_slice(sid('rpc'), 'eMBB', 1, 200)


def c_rest():
    body = json.dumps({'sid': sid('rest'), 'type': 'eMBB', 'cpu': 1, 'mem': 200}).encode()
    req = urllib.request.Request(rest_url, data=body, headers={'Content-Type': 'application/json'})
    urllib.request.urlopen(req).read()


def c_stub():
    stub.create_slice(sid('stub'), 'eMBB', 1, 200)


xml_bytes = len(dumps(('rpc0', 'eMBB', 1, 200), 'create_slice'))
rest_bytes = len(json.dumps({'sid': 'rest0', 'type': 'eMBB', 'cpu': 1, 'mem': 200}))
METHODS = [('XML-RPC (direct)', c_rpc, xml_bytes),
           ('REST/JSON (direct)', c_rest, rest_bytes),
           ('XML-RPC via logical name', c_stub, xml_bytes)]
N, ROUNDS, WARM = 200, 3, 50


def run(call):
    lat = []
    t0 = time.perf_counter()
    for _ in range(N):
        s = time.perf_counter()
        call()
        lat.append((time.perf_counter() - s) * 1000)
    dur = time.perf_counter() - t0
    jitter = statistics.mean(abs(a - b) for a, b in zip(lat[1:], lat))
    return statistics.mean(lat), sorted(lat)[int(0.95 * N)], jitter, N / dur


for _, call, _ in METHODS:
    for _ in range(WARM):
        call()

results = {name: [] for name, _, _ in METHODS}
for r in range(ROUNDS):
    for name, call, _ in METHODS[r:] + METHODS[:r]:      # rotate who goes first
        results[name].append(run(call))

print('median of %d rounds, %d calls per round (after %d warm-up calls)' % (ROUNDS, N, WARM))
print('%-26s %9s %8s %10s %12s %11s' % ('method', 'mean ms', 'p95 ms', 'jitter ms', 'calls/s', 'bytes/call'))
for name, _, nbytes in METHODS:
    m = [statistics.median(x[i] for x in results[name]) for i in range(4)]
    print('%-26s %9.2f %8.2f %10.2f %12.1f %11d' % (name, m[0], m[1], m[2], m[3], nbytes))
print('Via logical name minus direct XML-RPC = cost of transparency (one extra naming lookup per call).')
