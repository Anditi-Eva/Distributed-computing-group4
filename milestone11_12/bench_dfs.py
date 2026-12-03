"""Experiment C (Milestone 12 capstone): baseline (R=1) vs proposed (R=2), 1/5/10 concurrent users.
Needs a running cluster."""
import os
import statistics
import time
from concurrent.futures import ThreadPoolExecutor

import client
import common

cl = common.load_cluster()
nn = common.proxy(cl['namenode'], 30)
MB = 2
data = os.urandom(MB * 1024 * 1024)
print('system    users  write s  read s  p95 read s  MB/s   storage overhead')
for repl, label in ((1, 'baseline'), (2, 'proposed')):
    nn.set_repl(repl)
    for users in (1, 5, 10):
        def one(i, users=users, repl=repl):
            f = 'b_r%d_u%d_%d_%d' % (repl, users, i, int(time.time() * 1000))
            t = time.perf_counter()
            client.dfs_put(f, data, 'hot' if i % 2 == 0 else 'any')
            w = time.perf_counter() - t
            t = time.perf_counter()
            client.dfs_get(f)
            return w, time.perf_counter() - t
        before = nn.stats()
        t0 = time.perf_counter()
        with ThreadPoolExecutor(users) as ex:
            res = list(ex.map(one, range(users * 3)))
        dur = time.perf_counter() - t0
        reads = [r for _, r in res]
        after = nn.stats()
        overhead = (after['replicas'] - before['replicas']) / max(1, after['blocks'] - before['blocks'])
        print('%-9s %5d %8.2f %7.2f %11.2f %6.1f %10.1fx'
              % (label, users, statistics.mean(w for w, _ in res), statistics.mean(reads),
                 sorted(reads)[int(0.95 * len(reads))], len(res) * MB * 2 / dur,
                 overhead))
nn.set_repl(2)
