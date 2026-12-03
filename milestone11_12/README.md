# Milestones 11 and 12: RPC, Distributed Shared State, Distributed File System

Group 4 - ICS 2403 Distributed Computing and Applications - Distributed Network-Slicing Platform

Python standard library only. Tested end to end: `python run_tests.py` -> 16 of 16 checks pass.

## What is in here

| File | Role | Milestone |
|---|---|---|
| `worker.py` | One site (edge/core/cloud): RPC slice service, replicated state store, block storage, REST twin | 11 and 12 |
| `naming.py` | Logical names (`slice://embb-1`), heartbeat failure detector, failover | 11 (transparency) |
| `namenode.py` | File-system metadata, placement, re-replication. Argument 1 = baseline, 2 = proposed | 12 |
| `client.py` | RPC `Stub` with transparent retry, plus `dfs_put` / `dfs_get` | 11 and 12 |
| `common.py`, `cluster.json` | Shared helpers and the addresses of every component | both |
| `start_cluster.py` | Starts everything on one machine | dev |
| `run_tests.py` | Integration tests against real processes | both |
| `bench_rpc.py` | Experiment A: XML-RPC vs REST vs RPC through a logical name | 11 |
| `bench_state.py` | Experiment B: strong vs eventual consistency at 0/20/100 ms link delay | 11 |
| `bench_dfs.py` | Experiment C: baseline (R=1) vs proposed (R=2), 1/5/10 users | 12 |
| `failure_demo.py` | Failure -> Detection -> Recovery -> Restoration for the defence | 12 |

## Run it on one machine (start here)

    python start_cluster.py          # terminal 1 - leave it running
    python bench_rpc.py              # terminal 2
    python bench_state.py
    python bench_dfs.py
    # stop terminal 1 (Ctrl+C) before these two, they start their own cluster:
    python run_tests.py
    python failure_demo.py

## Run it on three machines (Nairobi edge PC, Dublin core, Tokyo cloud)

1. Copy this folder to every machine.
2. Edit `cluster.json` on every machine so the addresses are reachable from that machine.
   If your workers are behind SSH tunnels, point each address at the local end of the tunnel.
   Never open worker ports to the internet.
3. Start each piece by hand:

        # machine running the gateway / naming (for example Dublin)
        python naming.py
        python namenode.py 2
        # edge PC
        python worker.py edge
        # core machine
        python worker.py core
        # cloud machine
        python worker.py cloud
        # any machine, to run experiments
        python bench_rpc.py

4. For a failure on real machines, run `kill -9 <pid of worker.py>` and watch `naming.py`'s events.
   `failure_demo.py` and `run_tests.py` only work on one machine because they kill and restart processes.

## How this fits the platform you already built

`naming.py` mirrors what `host_pc/cached_naming.py` and the gateway's detector already do (logical
name -> owner, 1 s heartbeats, SUSPECT after 1 miss, DEAD after 3, failover, old owner becomes standby).
To plug the RPC layer into your real gateway, change one thing in `client.py`: in `Stub.__getattr__`,
replace the `resolve` call with a lookup against the gateway's name resolution. Everything else stays.

## Mapping to the course deliverables

- Milestone 11: RPC implementation = `Stub` + `worker.py` RPC functions; distributed state = `put/get/replicate/resync`;
  communication benchmarks = `bench_rpc.py`; consistency analysis = `bench_state.py`.
- Milestone 12: distributed storage = `namenode.py` + block storage; baseline vs proposed = `namenode.py 1` vs `2`;
  capstone experiment = `bench_dfs.py`; deliberate failure = `failure_demo.py`.

Report only numbers you measured on your own machines.
