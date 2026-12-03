"""Naming + failure detector. Usage: python naming.py

Clients never learn which machine owns a slice: they ask for a logical name
(for example slice://embb-1) and this service answers with the owner's address.
A heartbeat every second classifies each worker UP -> SUSPECT (1 miss) -> DEAD (3 misses).
When an owner is DEAD its names are re-pointed to the standby (failover); the old owner
becomes the standby, so it comes back as a copy and never runs the slice twice.

In your real repo this role is played by host_pc/cached_naming.py and the gateway's
failure detector; keep this file as the self-contained version for Milestones 11 and 12.
"""
import threading
import time

import common

cl = common.load_cluster()
W = cl['workers']
names, lock = {}, threading.Lock()
status = {s: 'UP' for s in W}
misses = {s: 0 for s in W}
events = []


def _log(msg):
    events.append([round(time.time(), 3), msg])


def register(name, owner, standby):
    with lock:
        names[name] = {'owner': owner, 'standby': standby}
    return True


def resolve(name):
    with lock:
        e = names.get(name)
        return W[e['owner']] if e else ''


def where(name):
    with lock:
        return dict(names.get(name, {}))


def worker_status():
    return dict(status)


def get_events():
    return list(events)


def _failover(site):
    with lock:
        for n, e in names.items():
            if e['owner'] == site and e['standby'] in W and status[e['standby']] != 'DEAD':
                e['owner'], e['standby'] = e['standby'], e['owner']
                _log('FAILOVER ' + n + ' -> ' + e['owner'])


def monitor():
    while True:
        for s, u in W.items():
            try:
                common.proxy(u, 1.0).ping()
                ok = True
            except Exception:
                ok = False
            if ok:
                misses[s] = 0
                if status[s] != 'UP':
                    status[s] = 'UP'
                    _log('RECOVERED ' + s)
            else:
                misses[s] += 1
                if misses[s] >= 3 and status[s] != 'DEAD':
                    status[s] = 'DEAD'
                    _log('DEAD ' + s)
                    _failover(s)
                elif misses[s] == 1 and status[s] == 'UP':
                    status[s] = 'SUSPECT'
                    _log('SUSPECT ' + s)
        time.sleep(1)


if __name__ == '__main__':
    threading.Thread(target=monitor, daemon=True).start()
    common.serve(common.port_of(cl['naming']), [register, resolve, where, worker_status, get_events])
