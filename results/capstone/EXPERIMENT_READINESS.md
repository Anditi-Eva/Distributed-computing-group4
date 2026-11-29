# Milestone 11/12 Capstone Experiment Readiness

This document separates existing measurements from the new HDFS-backed setup. The saved Milestone 12 data in this repository predates the HDFS integration; it is not HDFS performance evidence.

## Milestone 11

`host_pc/rpc_experiments.py` implements the RPC/state benchmark: warm-up exclusion, concurrent RPC latency and throughput, latency spread and jitter, versioned replicated writes, replica visibility, compare-and-set conflicts, tombstones, message estimates, and repeated direct-read samples for a synchronization-cost estimate. Run it against the current Compose deployment to refresh evidence. The current testbed is one gateway and two workers, so it does not establish multi-gateway consensus or broad cluster scalability.

## Milestone 12 and HDFS

The Compose deployment now includes the Apache `apache/hadoop:3.5.0` NameNode and two DataNodes. The gateway writes immutable, versioned file objects through WebHDFS and reads file bytes back from HDFS. Worker SQLite replicas provide version/checksum metadata, transaction preparation/commit, and read repair. HDFS is configured with target replication factor two and named persistent volumes versioned for the Hadoop image format.

`host_pc/storage_experiments.py` now requires HDFS, checks storage status, verifies each uploaded object through the gateway and directly from WebHDFS, and records the HDFS path and verification result in raw CSV/JSON. `host_pc/capstone_experiments.py` rejects a run if HDFS is unavailable and includes HDFS status in its manifest while exercising RPC, shared state, storage, naming, and process management.

## Remaining evaluation limits

- The HDFS NameNode, both DataNodes, workers, and gateway run on one Docker host. HDFS replication here is not independent-site durability.
- The current HDFS cluster has one NameNode, so the NameNode is a control-plane availability point.
- No Kerberos, tenant access control, or TLS is configured in this course deployment.
- Physical link bandwidth shaping and utilization are not measured. Worker delay/omission are application-level fault emulation; payload throughput is not wire bandwidth.
- Live cluster-size scaling and Docker CPU/memory quota sweeps remain unavailable in this fixed Compose topology.
- No HDFS benchmark results have been generated from the new configuration yet. Run `docker compose up -d --build`, verify both DataNodes using `docker compose exec --user hadoop hdfs-namenode /opt/hadoop/bin/hdfs dfsadmin -report`, then run `python host_pc/storage_experiments.py` and `python host_pc/rpc_experiments.py`.

## HDFS transaction behavior

File writes first prepare metadata on reachable workers, then create an immutable version path in HDFS, and finally commit worker metadata. A failed metadata commit can leave an unreferenced HDFS version object; logical reads/listing only expose versions referenced by committed worker metadata. Old HDFS versions are retained after logical deletion for recovery/audit and currently have no garbage-collection job.
