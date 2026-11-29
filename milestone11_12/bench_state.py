"""Experiment B (Milestone 11): strong vs eventual consistency at different link delays.
Needs a running cluster."""
import time

import common

cl = common.load_cluster()
W = cl['workers']
e, c = common.proxy(W['edge']), common.proxy(W['core'])
N = 100
print('mode      delay_ms  write ms  stale-read rate  messages/write')
for mode in ('strong', 'eventual'):
    for delay in (0, 20, 100):
        e.set_mode(mode, delay)
        stale = 0
        t_w = 0.0
        for i in range(N):
            s = time.perf_counter()
            e.put('bench', '%s-%d-%d' % (mode, delay, i))
            t_w += time.perf_counter() - s
            if c.get('bench')[0] != '%s-%d-%d' % (mode, delay, i):
                stale += 1
        time.sleep(0.3)
        print('%-9s %8d %9.2f %16.2f %15d' % (mode, delay, t_w / N * 1000, stale / N, len(W) - 1))
e.set_mode('strong', 0)
