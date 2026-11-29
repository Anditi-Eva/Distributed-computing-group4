"""Start the whole cluster on this machine (for development and for the tests).
Usage: python start_cluster.py [replication_factor]
For the real three-machine deployment see README.md (start each piece by hand)."""
import os
import subprocess
import sys
import time
import xmlrpc.client

import common

procs = {}


def _spawn(label, script, *args):
    procs[label] = subprocess.Popen(
        [sys.executable, os.path.join(common.HERE, script)] + [str(a) for a in args],
        stdout=subprocess.DEVNULL)


def start_worker(site):
    _spawn(site, 'worker.py', site)


def kill(label):
    """Simulate a crash (kill -9 equivalent)."""
    p = procs.pop(label, None)
    if p:
        p.kill()
        p.wait()


def _up(url):
    try:
        common.proxy(url, 0.5).system.listMethods()
    except xmlrpc.client.Fault:
        return True
    except Exception:
        return False
    return True


def wait_ready(timeout=20):
    cl = common.load_cluster()
    urls = [cl['naming'], cl['namenode']] + list(cl['workers'].values())
    t0 = time.time()
    while time.time() - t0 < timeout:
        if all(_up(u) for u in urls):
            return
        time.sleep(0.2)
    raise RuntimeError('cluster did not start')


def start_all(repl=2):
    cl = common.load_cluster()
    _spawn('naming', 'naming.py')
    _spawn('namenode', 'namenode.py', repl)
    for site in cl['workers']:
        start_worker(site)
    wait_ready()


def stop_all():
    for label in list(procs):
        kill(label)


if __name__ == '__main__':
    start_all(int(sys.argv[1]) if len(sys.argv) > 1 else 2)
    print('cluster running (naming 9000, namenode 9200, workers 9101-9103). Ctrl+C to stop.')
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        stop_all()
