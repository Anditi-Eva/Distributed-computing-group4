"""Client side: the RPC stub with transparent failover, and the file-system client."""
import time
import xmlrpc.client
from xmlrpc.client import Binary

import common

cl = common.load_cluster()
W = cl['workers']
BLOCK = 1024 * 1024


class Stub:
    """Client stub for a logical name, e.g. Stub('slice://embb-1').create_slice(...)

    Every call: resolve the name -> call the owner -> if the owner is unreachable, wait,
    resolve again (the naming service may have failed over) and retry.
    That is location + failure transparency. Retrying means AT-LEAST-ONCE semantics,
    which is safe here because create_slice is idempotent.
    """

    def __init__(self, logical, retries=12, wait=0.5):
        self.logical, self.retries, self.wait = logical, retries, wait
        self.last_attempts = 0

    def __getattr__(self, method):
        def call(*args):
            err = None
            for attempt in range(1, self.retries + 1):
                self.last_attempts = attempt
                try:
                    url = common.proxy(cl['naming']).resolve(self.logical)
                    if not url:
                        raise LookupError('unknown name ' + self.logical)
                    return getattr(common.proxy(url, 2.0), method)(*args)
                except xmlrpc.client.Fault:
                    raise                       # the server ran and reported an error: do not retry
                except Exception as e:          # unreachable / timeout: retry
                    err = e
                    time.sleep(self.wait)
            raise err
        return call


def dfs_put(fname, data, hint='any'):
    nn = common.proxy(cl['namenode'], 5)
    blocks = nn.allocate(fname, max(1, -(-len(data) // BLOCK)), hint)
    for i, b in enumerate(blocks):
        chunk = data[i * BLOCK:(i + 1) * BLOCK]
        for n in b['locs']:
            common.proxy(W[n], 10).put_block(b['id'], Binary(chunk))


def dfs_get(fname):
    nn = common.proxy(cl['namenode'], 5)
    out = []
    for b in nn.lookup(fname):
        for n in b['locs']:                     # try each replica in order: failover
            try:
                out.append(common.proxy(W[n], 10).get_block(b['id']).data)
                break
            except Exception:
                continue
        else:
            raise IOError('block lost: ' + b['id'])
    return b''.join(out)
