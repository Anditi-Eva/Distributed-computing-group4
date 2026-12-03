"""Integration tests against real processes. Usage: python run_tests.py
Starts its own local cluster, so stop any cluster you started by hand first."""
import os
import sys
import time
import json
import urllib.request

import common
import start_cluster as sc
import client

cl = common.load_cluster()
W = cl['workers']
results = []


def check(name, cond, extra=''):
    print(('PASS  ' if cond else 'FAIL  ') + name + ('  (' + extra + ')' if extra else ''))
    results.append(bool(cond))


def nm():
    return common.proxy(cl['naming'])


def wait_up(site, timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if nm().worker_status().get(site) == 'UP':
            return True
        time.sleep(0.3)
    return False


sc.start_all(2)
try:
    # ---------- Milestone 11: RPC through a logical name
    nm().register('slice://embb-1', 'edge', 'core')
    s = client.Stub('slice://embb-1')
    rec = s.create_slice('s1', 'eMBB', 1, 200)
    check('RPC create_slice through logical name', rec.get('sid') == 's1')
    check('RPC get_slice through logical name', s.get_slice('s1').get('type') == 'eMBB')
    check('create_slice is idempotent (retry-safe)', s.create_slice('s1', 'URLLC', 9, 9).get('type') == 'eMBB')
    check('slice state replicated to core', common.proxy(W['core']).get('slice:s1')[0] is not None)

    edge_port = common.port_of(W['edge'])
    req = urllib.request.Request('http://127.0.0.1:%d/slice' % (edge_port + 1000),
                                 data=json.dumps({'sid': 'r1', 'type': 'mMTC', 'cpu': 1, 'mem': 50}).encode(),
                                 headers={'Content-Type': 'application/json'})
    check('REST twin works', json.loads(urllib.request.urlopen(req).read()).get('sid') == 'r1')

    # ---------- Milestone 11: distributed state, strong vs eventual
    e, c = common.proxy(W['edge']), common.proxy(W['core'])
    e.set_mode('strong', 20)
    stale = sum(1 for i in range(20) if (e.put('k', i), c.get('k')[0])[1] != i)
    check('strong consistency: no stale reads', stale == 0, 'stale=%d/20' % stale)
    e.set_mode('eventual', 50)
    stale = sum(1 for i in range(20, 40) if (e.put('k', i), c.get('k')[0])[1] != i)
    check('eventual consistency: stale reads occur', stale > 0, 'stale=%d/20' % stale)
    e.set_mode('strong', 0)
    time.sleep(0.5)

    # ---------- Milestone 11: failure transparency (owner crashes, client does not notice)
    nm().register('slice://embb-1', 'edge', 'core')
    t0 = time.time()
    sc.kill('edge')
    rec = s.get_slice('s1')
    dt = time.time() - t0
    check('client call survives owner crash', rec.get('sid') == 's1',
          'service restored after %.2fs, %d attempts' % (dt, s.last_attempts))
    check('naming re-pointed to the standby', nm().where('slice://embb-1').get('owner') == 'core')
    sc.start_worker('edge')
    check('restarted worker detected as UP', wait_up('edge'))
    time.sleep(1)
    check('restarted worker resynced its state', common.proxy(W['edge']).get('slice:s1')[0] is not None)

    # ---------- Milestone 12: file system, proposed (R=2)
    nn = common.proxy(cl['namenode'], 30)
    data = os.urandom(3 * 1024 * 1024 + 123)
    client.dfs_put('t_r2', data)
    check('DFS write/read round trip (R=2)', client.dfs_get('t_r2') == data)
    sc.kill('core')
    time.sleep(0.3)
    check('read survives loss of one node (R=2)', client.dfs_get('t_r2') == data)
    fixed = nn.rereplicate()
    check('re-replication restores redundancy', fixed == 4, 'copies made: %d' % fixed)
    sc.start_worker('core')
    wait_up('core')

    # ---------- Milestone 12: file system, baseline (R=1)
    nn.set_repl(1)
    files = {}
    for i in range(4):
        files['t_r1_%d' % i] = os.urandom(2 * 1024 * 1024)
        client.dfs_put('t_r1_%d' % i, files['t_r1_%d' % i])
    ok = sum(1 for f, d in files.items() if client.dfs_get(f) == d)
    check('DFS round trip (R=1)', ok == 4)
    sc.kill('edge')
    time.sleep(0.3)
    lost = 0
    for f in files:
        try:
            client.dfs_get(f)
        except IOError:
            lost += 1
    check('baseline loses data when a node dies (R=1)', lost > 0, '%d of 4 files unreadable' % lost)
    sc.start_worker('edge')
    nn.set_repl(2)
finally:
    sc.stop_all()

print('\n%d of %d checks passed' % (sum(results), len(results)))
sys.exit(0 if all(results) else 1)
