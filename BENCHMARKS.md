# Patchbay 0.1.0 and 0.2.0 Benchmarks

The in-memory benchmark measures the cost of recording admission decisions. The cluster benchmark measures TCP admission and live text delivery through the example application, including gRPC and Raft where relevant. These are separate workloads with separate results. A binding in the first workload is a C++ object. In the second it corresponds to a live TCP connection.

Think of Alice taking a slot on worker B. A **hold** test keeps Alice's slot and the other successful slots open as it measures admission. A **churn** test closes each binding after using it so the next admission can take its place. **p50** is the median time. **p99** is the time such that about 99 of every 100 sampled operations finish within it. **Peak RSS** is the high-water mark of resident memory for the process. [Placement and Admission](GUIDE.md#placement-and-admission) · [Testing and Measurements](GUIDE.md#testing-and-measurements)

The baseline measurements used Patchbay 0.1.0 at `08f3976`. The follow-up compares that baseline with the changes included in 0.2.0. Measurements used one shared Linux x86-64 host with an Intel Core i7-10850H, 12 logical CPUs, about 31 GiB of RAM, and GCC 13 release builds. Cluster workers ran in separate Linux containers with independent state on tmpfs. This setup exercises connections, mutual TLS, Raft and SQLite code paths. Disk persistence under fsync on deployment storage, independent host CPU budgets, actual NIC bandwidth and cross-site latency were outside the measurements.

## In-Memory Admission

One logical destination ran in one process. Each issuer used the public `InMemoryCore` admission interface and distinct request and session IDs. The hold test timed reserve and bind, retained all bindings, verified the destination's active count and refused an overflow request before closing all bindings. The churn test timed reserve, bind, and close. The final active and pending counts were zero. Small and medium points are medians of three fresh processes. The million-binding point is one run. Peak RSS includes the library, retained decisions, benchmark data, and binding handles.

| Workload | Total Sessions | Issuers | Operations/s | p50 | p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Hold | 10,000 | 1 | 207,752 | 4.01 µs | 10.97 µs | 20 MiB |
| Hold | 100,000 | 1 | 196,396 | 4.41 µs | 9.26 µs | 175 MiB |
| Hold | 500,000 | 1 | 184,438 | 4.69 µs | 18.30 µs | 861 MiB |
| Hold | 1,000,000 | 1 | 165,665 | 5.79 µs | 17.79 µs | 1.68 GiB |
| Churn | 100,000 | 1 | 236,345 | 3.80 µs | 7.53 µs | 102 MiB |
| Churn | 100,000 | 2 | 179,751 | 5.52 µs | 56.08 µs | 102 MiB |
| Churn | 100,000 | 4 | 172,624 | 4.65 µs | 91.07 µs | 102 MiB |
| Churn | 100,000 | 8 | 173,756 | 4.75 µs | 480.12 µs | 102 MiB |
| Churn | 100,000 | 12 | 172,771 | 4.79 µs | 477.60 µs | 102 MiB |

The million-binding point was the largest sampled, with the benchmark's count capped there. Additional issuers slowed churn against the same destination and increased the tail. From 100,000 to 1,000,000 held bindings, peak memory grew close to linearly. The churn workload also retained substantial memory despite closing every binding. Patchbay retains outcomes for exact retries, so a connection count alone cannot budget the memory of a long-lived process with high churn.

## Cluster Admission

Admission runs against the chat example. Eight client issuers fill a staged population while keeping successful connections open. Each attempt opens an ingress TCP connection, sends the request, then follows the admission ticket and binds at the selected worker. The measured latency includes both connections. Each measured request gets one attempt. Before the measured stages, separate warm-up requests check the destination from candidate ingresses. The demo configures 64 viewer slots per worker.

| Mode | Workers and Voters | Held Viewers | Last Increase | Completed/s in Last Increase | Last Increase p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Solo | 1 | 64 | 32 | 497 | 21.1 ms |
| Coordinator | 3 | 192 | 128 | 283 | 38.4 ms |
| Peer | 3 | 192 | 128 | 383 | 36.8 ms |
| Peer | 5 | 320 | 256 | 169 | 61.7 ms |
| Peer | 7 | 448 | 384 | 186 | 57.1 ms |
| Peer | 11 | 704 | 640 | 130 | 74.5 ms |

Each reported fill reached the demo's configured ceiling, and a further request was declined. The rates are single observations from the last increase, with fresh deployment state for each topology. They depend on ingress, voter placement, and work sharing with the other processes on this machine. More workers added viewer slots but did not increase the tested rate of new connections.

### Startup Admission

`READY` in the chat example confirms the local join. Some early ingress and destination pairs returned `WAIT` even after every container reported `READY`. In one three-worker coordinator run, none of the first 192 attempts succeeded. A separate run with successful warm-up reached all 192. In the three- and eleven-worker peer tests, all ingress and destination pairs accepted fresh requests after the initial matrix and a further two-second pause. The chat protocol reports several different admission statuses as `WAIT`, so the exact status on the early attempts is unresolved.

### Live Fan-Out

For each population of 1, 4, and 16 viewers on one worker, a source sent 12 text messages of roughly 240 bytes. The driver waited until every viewer received a message before sending the next. In the one-worker run, the median time to the last viewer was about 100 ms. In the 3- to 11-worker runs, median remote delivery was about 102–105 ms. All tested messages arrived and the origin worker logged one relay to the receiving worker in each distributed run. These latencies include the demo's polling loops. This workload checks sharing and slowest-viewer latency at a small population. A larger sustained payload test is needed to measure relay throughput or saturation.

## Failure Coverage

The Linux transport suite passed with separate processes for TLS peers, voters and workers. It covered rejected TLS configurations, booking recovery, graceful drain, relay delivery and withdrawal, worker replacement, checkpoint catch-up, voter promotion, leadership transfer, and voter removal in both modes. These are verified recovery scenarios without a sustained foreground workload. The existing chat suite covers reconnect and source handoff after separate network disconnects. Neither suite establishes recovery time or admission latency during sustained overload.

The strongest next measurements would keep the offered rate fixed while varying source count, egress bitrate, pending reservations and slow consumers. Separate physical Linux hosts, actual disks, a fault under sustained load, and a longer churn soak are necessary to establish a deployment envelope.

## Follow-Up Performance Measurements

The performance changes below were measured in isolated builds and are applied in the runtime source. The figures show the before-and-after measurements from those builds.

The original peer topology made every chat worker a voter. Patchbay's library membership keeps these roles separate. A worker joins to become eligible for placement and admission. A voter enters through the initial shard configuration or through a separately committed promotion. A steady-state admission can use several authority commands, and each committed command needs a majority. With three voters that is two replicas. With seven it is four. Both sizes can serve the same number of workers.

### Worker Count and Quorum Size

This follow-up sends the same 128-connection workload through balanced ingress and uses the same number of client issuers. The table compares the last 64 connections. All three configurations used two shards. The worker-only cases used the first three nodes as voters on both shards and admitted the remaining nodes as workers. All containers still ran on the same physical host. Their traffic went through the local bridge, so the physical NIC was outside this test.

| Workers | Voters per Shard | Admissions/s | p99 |
| ---: | ---: | ---: | ---: |
| 3 | 3 | 384 | 26.5 ms |
| 7 | 3 | 362 | 31.9 ms |
| 7 | 7 | 128 | 78.3 ms |

Increasing voters at fixed worker count accounted for most of the observed drop. Adding serving workers can still affect admission because ingress samples the load on active workers. The baseline obtains those samples before applying the requested eligibility list. The updated runtime applies the list first and retains the authenticated destination's final capacity check. With seven workers, three voters and one eligible remote worker per request, it reduced the load requests from six to one. Across three alternating runs, the last-stage median rose from 228 to 389 admissions/s and p99 fell from 42.3 to 30.5 ms. Individual throughput runs ranged from 206 to 363/s at baseline and 324 to 406/s with filtering. These results characterize pinned eligibility on the local deployment.

For a physical-host scale test, use one or two serving workers per host and hold the number of voters per shard fixed. Distribute ingress and offer the same request mix to each deployment. Repeat with independently led authority shards spread across hosts. Measure admissions and payload throughput separately. This distinguishes extra serving capacity from extra capacity to commit authority decisions.

### In-Memory Tail Stability

Five alternating runs at each concurrency level measured 200,000 reserve, bind, and close operations against one destination. A shorter first-booking path improved throughput by itself, while its p99 regressed at high concurrency. The applied version also keeps membership and subscription updates exclusive, serializes each logical session on a stripe, and makes the request and binding tables independently synchronized. Its pending control writers prevent new admission readers from continuously entering ahead of them.

| Concurrent Issuers | Baseline Ops/s | Prototype Ops/s | Baseline p50 | Prototype p50 | Baseline p99 | Prototype p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 235,457 | 293,571 | 3.7 µs | 2.8 µs | 7.6 µs | 7.0 µs |
| 4 | 172,865 | 206,908 | 4.9 µs | 17.5 µs | 184.0 µs | 46.6 µs |
| 8 | 171,169 | 186,328 | 4.9 µs | 39.6 µs | 481.7 µs | 101.7 µs |
| 12 | 168,042 | 175,553 | 5.0 µs | 61.9 µs | 597.4 µs | 176.0 µs |

The prototype trades some median latency under contention for a substantially shorter tail and higher completions per second. The measurements use clients that issue the next operation after the previous one completes. An offered-rate test still needs to measure the queue that forms when arrivals exceed completions.

In three additional runs, a control thread called `read_node()` approximately every 2 ms while admissions churned. At eight issuers, median control-read p99 fell from 9.35 ms to 46 µs and median churn throughput rose from 168,085 to 186,203 operations/s. A separate 100-round test raced 12 issuers for one slot and verified one successful reservation, a single bind, and zero occupied slots after concurrent close.

### Performance Work Across the Library

| Area | Change to Evaluate | Acceptance Check |
| --- | --- | --- |
| In-memory admission | Limit competing sessions to separate locks and retain a short exclusive membership boundary. Evaluate the change with ordinary admission and control work running together. | Throughput and p50/p95/p99 under stepped and steady offered load. Verify exact retries, capacity limits, single bind, and drain progress. |
| Peer placement | Apply eligibility before making load RPCs. For unrestricted placement, measure whether bounded concurrent probes improve the tail. | Count load RPCs and track admissions when an eligible or irrelevant worker is slow. A missing eligible sample must not become a retained capacity rejection. |
| Raft and SQLite | Trace a fresh admission by command, RPC and transaction. Eliminate redundant current-record reads where the same revision can be compared at commit. Evaluate combining the verified reply and ticket write in one conditional command. | Fewer authority commits and lower admission p99 while preserving lost-reply recovery and durable restart. Measure fsync before evaluating group commit. |
| Source placement and directory | Profile assigned-source counts and sparse directory updates. If scans dominate, maintain per-process counts and a revision index that includes removals. | Compare results to full scans and verify that a delayed observation cannot publish a replaced or retired stream. |
| Relays | Measure attachment during slow retirement and delivery at growing fan-out. Move joins of ended relay tasks outside the registry lock if they account for attachment latency. | Compare attach p99, delivery rate, queue memory and overruns. Keep one remote feed per exact key and verify that authorization withdrawal stops delivery. |
