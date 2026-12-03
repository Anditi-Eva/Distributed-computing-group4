"""Deliberate failures for the oral defence: Failure -> Detection -> Recovery -> Service restoration.
Starts its own local cluster (stop any other cluster first). Takes about 35 seconds.
On the real 3-machine deployment, do the same by hand: kill -9 the worker process."""
import os
import threading
import time

import client
import common
import start_cluster as sc

cl = common.load_cluster()


def summarize(log):
    total = len(log)
    ok = sum(1 for _, o, _ in log if o)
    longest, start = 0.0, None
    for t, o, _ in log:
        if not o and start is None:
            start = t
        if o and start is not None:
            longest = max(longest, t - start)
            start = None
    if start is not None:
        longest = max(longest, log[-1][0] - start)
    return ok / total, longest, max(d for _, _, d in log)


def probe(log, fn, period, stop, t0):
    while not stop.is_set():
        s = time.time()
        try:
            fn()
            ok = True
        except Exception:
            ok = False
        log.append((s - t0, ok, time.time() - s))
        time.sleep(period)


sc.start_all(2)
try:
    nn = common.proxy(cl['namenode'], 30)
    data = os.urandom(6 * 1024 * 1024)
    nn.set_repl(1)
    client.dfs_put('f_R1', data)
    nn.set_repl(2)
    client.dfs_put('f_R2', data)

    print('EXPERIMENT A: storage. Core data node crashes at 2 s, re-replication at 3 s, node restarts at 5 s.')
    logs = {'baseline R=1': [], 'proposed R=2': []}
    stop, t0 = threading.Event(), time.time()
    th = [threading.Thread(target=probe, args=(logs['baseline R=1'], lambda: client.dfs_get('f_R1'), 0.2, stop, t0)),
          threading.Thread(target=probe, args=(logs['proposed R=2'], lambda: client.dfs_get('f_R2'), 0.2, stop, t0))]
    for t in th:
        t.start()
    time.sleep(2)
    sc.kill('core')
    print('  t=2s  FAILURE: core data node killed')
    time.sleep(1)
    t_r = time.time()
    fixed = nn.rereplicate()
    print('  t=3s  RECOVERY: %d block copies re-created in %.2f s' % (fixed, time.time() - t_r))
    time.sleep(2)
    sc.start_worker('core')
    print('  t=5s  core data node restarted')
    time.sleep(3)
    stop.set()
    for t in th:
        t.join()
    for k, lg in logs.items():
        a, longest, mx = summarize(lg)
        print('  %-13s availability %.3f   longest outage %.2f s' % (k, a, longest))

    print('\nEXPERIMENT B: RPC. Owner (edge) crashes at 2 s, restarts at 8 s; client uses the logical name.')
    time.sleep(2)
    common.proxy(cl['naming']).register('slice://demo', 'edge', 'core')
    st = client.Stub('slice://demo')
    st.create_slice('demo1', 'URLLC', 1, 200)
    log, stop, t0 = [], threading.Event(), time.time()
    t = threading.Thread(target=probe, args=(log, lambda: st.get_slice('demo1')['sid'], 0.1, stop, t0))
    t.start()
    time.sleep(2)
    sc.kill('edge')
    print('  t=2s  FAILURE: edge worker (owner) killed')
    time.sleep(6)
    sc.start_worker('edge')
    print('  t=8s  edge worker restarted')
    time.sleep(4)
    stop.set()
    t.join()
    a, longest, mx = summarize(log)
    print('  availability %.3f   slowest client call (outage hidden by retry) %.2f s' % (a, mx))
    for ts, msg in common.proxy(cl['naming']).get_events():
        print('  naming event  %s  %s' % (time.strftime('%H:%M:%S', time.localtime(ts)), msg))
finally:
    sc.stop_all()
