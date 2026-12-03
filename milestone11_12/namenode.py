"""Distributed file system metadata server. Usage: python namenode.py 2

The argument is the replication factor: 1 = BASELINE (one copy, round-robin),
2 = PROPOSED (two copies, hot data placed Edge-first, replica failover, re-replication).
It can be changed while running with set_repl().
"""
import sys
import threading

import common

cl = common.load_cluster()
W = cl['workers']
cfg = {'repl': int(sys.argv[1]) if len(sys.argv) > 1 else 2}
meta, rr = {}, [0]
lock = threading.Lock()


def set_repl(r):
    cfg['repl'] = int(r)
    return True


def alive(n):
    try:
        common.proxy(W[n], 1.0).ping()
        return True
    except Exception:
        return False


def allocate(fname, nblocks, hint):
    live = [n for n in W if alive(n)]
    order = ['edge', 'core', 'cloud'] if hint == 'hot' else ['core', 'cloud', 'edge']
    blocks = []
    with lock:
        for i in range(nblocks):
            if cfg['repl'] == 1:                       # baseline
                locs = [live[rr[0] % len(live)]]
                rr[0] += 1
            else:                                      # proposed
                locs = [n for n in order if n in live][:cfg['repl']]
            blocks.append({'id': fname + '_' + str(i), 'locs': locs})
        meta[fname] = blocks
    return blocks


def lookup(fname):
    return meta.get(fname, [])


def rereplicate():
    """Copy blocks that have fewer live copies than the replication factor. Returns copies made."""
    fixed = 0
    live = [n for n in W if alive(n)]
    with lock:
        for blocks in meta.values():
            for b in blocks:
                have = [n for n in b['locs'] if n in live]
                if not have:
                    continue
                for n in live:
                    if len(have) >= cfg['repl']:
                        break
                    if n not in have:
                        data = common.proxy(W[have[0]], 10).get_block(b['id'])
                        common.proxy(W[n], 10).put_block(b['id'], data)
                        have.append(n)
                        fixed += 1
                b['locs'] = have
    return fixed


def stats():
    blocks = sum(len(b) for b in meta.values())
    replicas = sum(len(x['locs']) for b in meta.values() for x in b)
    return {'blocks': blocks, 'replicas': replicas}


if __name__ == '__main__':
    common.serve(common.port_of(cl['namenode']), [set_repl, allocate, lookup, rereplicate, stats])
