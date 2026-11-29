"""One worker site (edge / core / cloud). Usage: python worker.py edge

Each worker hosts three things behind one XML-RPC port:
  1. RPC slice service   (create_slice / get_slice)           -> Milestone 11
  2. Replicated state    (put / get / replicate / snapshot)   -> Milestone 11 (distributed shared state)
  3. Block storage       (put_block / get_block)              -> Milestone 12 (distributed file system)
plus a tiny REST endpoint on port+1000 for the RPC-versus-REST comparison.
"""
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from xmlrpc.client import Binary

import common

name = sys.argv[1]
cl = common.load_cluster()
my_port = common.port_of(cl['workers'][name])
peers = {n: u for n, u in cl['workers'].items() if n != name}

store, clock, lock = {}, [0], threading.Lock()      # key -> (value, lamport timestamp)
cfg = {'mode': 'strong', 'delay_ms': 0}
bdir = os.path.join(common.HERE, 'blocks_' + name)
os.makedirs(bdir, exist_ok=True)


def ping():
    return name


# ---------------------------------------------------------------- replicated state
def set_mode(mode, delay_ms=0):
    """mode = 'strong' (wait for peers) or 'eventual' (reply first, copy later).
    delay_ms emulates a slow Edge-Core-Cloud link."""
    cfg['mode'], cfg['delay_ms'] = mode, int(delay_ms)
    return True


def _push(key, value, ts):
    if cfg['delay_ms']:
        time.sleep(cfg['delay_ms'] / 1000.0)
    for u in peers.values():
        try:
            common.proxy(u, 1.0).replicate(key, value, ts)
        except Exception:
            pass            # a dead peer must not block the write; it resyncs on return


def put(key, value):
    with lock:
        clock[0] += 1
        ts = clock[0]
        store[key] = (value, ts)
    if cfg['mode'] == 'strong':
        _push(key, value, ts)
    else:
        threading.Thread(target=_push, args=(key, value, ts), daemon=True).start()
    return ts


def replicate(key, value, ts):
    with lock:
        clock[0] = max(clock[0], ts) + 1            # Lamport clock rule
        if key not in store or store[key][1] < ts:  # newest timestamp wins
            store[key] = (value, ts)
    return True


def get(key):
    with lock:
        v, ts = store.get(key, (None, 0))
    return [v, ts]


def snapshot():
    with lock:
        return [[k, v, t] for k, (v, t) in store.items()]


def resync():
    """On (re)start pull everything from the first live peer: crash recovery."""
    for u in peers.values():
        try:
            for k, v, t in common.proxy(u, 3.0).snapshot():
                replicate(k, v, t)
            return True
        except Exception:
            continue
    return False


# ---------------------------------------------------------------- RPC slice service
def create_slice(sid, stype, cpu, mem):
    """Idempotent: calling it twice with the same sid changes nothing, so a retry is safe."""
    cur = get('slice:' + sid)[0]
    if cur is not None:
        return cur
    rec = {'sid': sid, 'type': stype, 'cpu': cpu, 'mem': mem, 'owner': name}
    put('slice:' + sid, rec)
    return rec


def get_slice(sid):
    return get('slice:' + sid)[0] or {}


# ---------------------------------------------------------------- block storage
def put_block(bid, data):
    with open(os.path.join(bdir, bid), 'wb') as f:
        f.write(data.data)
    return True


def get_block(bid):
    with open(os.path.join(bdir, bid), 'rb') as f:
        return Binary(f.read())


def has_block(bid):
    return os.path.exists(os.path.join(bdir, bid))


# ---------------------------------------------------------------- REST twin of create_slice
class RestHandler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        n = int(self.headers.get('Content-Length', 0))
        d = json.loads(self.rfile.read(n))
        body = json.dumps(create_slice(d['sid'], d['type'], d['cpu'], d['mem'])).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == '__main__':
    rest = ThreadingHTTPServer(('0.0.0.0', my_port + 1000), RestHandler)
    threading.Thread(target=rest.serve_forever, daemon=True).start()
    threading.Timer(0.5, resync).start()
    common.serve(my_port, [ping, set_mode, put, replicate, get, snapshot, resync,
                           create_slice, get_slice, put_block, get_block, has_block])
