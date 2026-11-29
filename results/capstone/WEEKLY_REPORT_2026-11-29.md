# Weekly Project Report: Milestones 11 and 12

**Reporting period:** 23–29 November 2026  
**Prepared:** 29 November 2026  
**Project status:** Milestone 12 capstone integration; Milestone 11 RPC and shared-state evaluation

## Work completed

- Improved the Milestone 11 benchmark to exclude warm-up calls, report latency variation and consecutive-sample jitter, and base its synchronization-overhead estimate on repeated direct-read samples.
- Added a combined live capstone workload that sweeps concurrent users across RPC, replicated state, and replicated file storage, checks downloaded file contents, records resource observations, and exercises file-backed process creation, naming, lookup, and termination.
- Added optional worker delay/omission fault injection and a service-fault recovery-time trial to the combined workload.
- Updated the README with run instructions and clarified the difference between application-level measurements and physical network measurements.
- Revised the capstone readiness audit to describe the current worker fault-control endpoints and the new experiment coverage.

## Current project milestone

The project is in **Milestone 12: Distributed File System and Telecom Capstone**, building on Milestone 11’s RPC and distributed shared-state components. The implementation integrates the gateway, edge/core workers, replicated storage, naming, process management, and distributed communication. The deployment currently uses two workers and one gateway on a single Docker host.

## Challenges and solutions

- **Evaluation was split across component experiments.** Added a combined workload that measures RPC, state, storage, and process/naming behavior in one run and saves a run manifest plus raw operation data.
- **The earlier synchronization estimate used one direct-read sample.** Updated the Milestone 11 benchmark to gather repeated direct-read samples and report jitter and latency spread. The estimate remains a comparison of means and is not a network-isolated measurement.
- **The prior readiness audit incorrectly described fault injection as disconnected.** Inspection found live `/chaos/inject` and `/chaos/clear` worker endpoints; the audit and new runner now use those endpoints.
- **The available deployment cannot represent a multi-site cluster or physical bandwidth shaping.** The new report and experiment documentation label delay/omission as application-level fault emulation and payload throughput as application goodput, not physical link utilization.

## Experimental results

The figures below are from the **previously saved local Docker Compose runs**, not new runs from this reporting period.

### Milestone 11

- 100 of 100 concurrent RPC ping calls succeeded at concurrency 10.
- RPC throughput was 102.50 calls/s; mean latency was 94.40 ms and p95 latency was 202.71 ms.
- 30 versioned writes had 30 matching replica checks. Mean write latency was 124.76 ms and throughput was 6.45 writes/s.
- Compare-and-set admitted one writer and rejected one conflicting writer; tombstones were visible on both workers.
- Reported synchronization overhead was 114.63 ms, estimated from write latency and a single direct-read sample in that saved run. The updated repeated-sample method has not yet been run.

### Milestone 12

- 20 files of 4 KiB each were uploaded and verified by content/checksum; total verified payload was 81,920 bytes.
- Mean upload latency was 111.82 ms; p95 was 133.48 ms. Mean download latency was 24.35 ms; p95 was 35.89 ms.
- End-to-end upload throughput was 6.71 files/s. The concurrent conditional-write trial produced one commit and one version conflict.
- The saved report records a controlled single-worker outage: writes and reads succeeded on the remaining worker, and a later read repaired the returned worker’s replica.

These measurements describe one two-worker, single-host setup and workload. No new results have yet been generated with the combined capstone runner or updated Milestone 11 benchmark.

## Planned activities for the next reporting period

1. Run the updated Milestone 11 benchmark against the active Compose deployment and save the new CSV/JSON results.
2. Run the combined capstone workload at several user-concurrency levels; include a normal run, a delay/omission run, and a service-fault recovery trial.
3. Review the operation logs and resource snapshots for failures, consistency issues, and CPU/memory trends; document any issues and rerun after fixes.
4. Refresh the Milestone 11 and Milestone 12 results summaries using the new runs, keeping old and new run IDs traceable.
5. Record the remaining deployment limits: fixed worker count, one host, and no physical link-bandwidth shaping.
