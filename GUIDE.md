# How Patchbay Works

Alice wants to watch a front-door camera. Worker A can reach the camera, and worker B has room for another viewer. The application lets Alice connect to B, while A reads the camera and sends B one copy of the video. When Bob joins B and asks for the same authorized version of the video, B can use that same copy for both viewers. The application opens the camera, verifies the viewers, and delivers video to their sockets. Patchbay coordinates placement and carries the relayed bytes between workers in the networked runtime.

| If You Want to Follow | Start With |
| --- | --- |
| A worker starting, moving, or restarting | [Worker Identity](#worker-identity) and [Enrollment and Revisions](#enrollment-and-revisions) |
| Alice's connection and its capacity slot | [Placement and Admission](#placement-and-admission) and [Admission Retries](#admission-retries) |
| The camera opening, reconnecting, or moving | [Source Ownership](#source-ownership) and [Source Recovery](#source-recovery) |
| Video reaching Alice and Bob | [Subscriptions and Relays](#subscriptions-and-relays) |
| Agreement across machines and recovery after failure | [Authority and Quorum](#authority-and-quorum) and [Logs and Snapshots](#logs-and-snapshots) |
| TLS, addresses, capacity settings, packaging, or tests | [Peer Transport](#peer-transport), [Runtime Settings](#runtime-settings), [Build and Examples](#build-and-examples), and [Testing and Measurements](#testing-and-measurements) |

## Worker Identity

The **host** is the application that embeds Patchbay. In the camera example, the host knows the camera URL, holds its credentials, checks Alice's login, and owns the viewer socket. A **cluster** is a group of instances of that application working together. Its `cluster_id` scopes peer messages and admission tickets. Staging and production can both have a node named `worker-a`. A ticket from staging still names the staging cluster when somebody presents it in production.

| Term | Camera Example |
| --- | --- |
| **Node ID** | `worker-a` is A's stable name in the cluster. The name stays with A across ordinary restarts and address changes. |
| **Process** | One running copy of the host. A replacement after a restart is a different process. |
| **Worker Incarnation** | `a-first` identifies the old process and `a-second` identifies its replacement. An operation naming `a-first` cannot act on `a-second` simply because both use `worker-a`. |
| **Worker** | A joined process that can be assigned source or session work. A can own the camera, serve viewers, or do both. |
| **Endpoint** | The node ID, dial address, and TLS certificate name that let a peer find and verify A. |
| **Dial Address** | Where to open a connection, such as `10.0.0.4:5000`. The **dialer** opens that connection. |
| **TLS Certificate Name** | The name the peer expects A to prove when they connect. A can change its dial address and keep this identity. |

An **active** worker can receive new assignments. A **draining** worker stops receiving new work and finishes sessions or hands off sources. A worker that has **left** is out of service. After a crash, the operator can retire the exact old worker incarnation once the host confirms it stopped. A replacement joins with a fresh incarnation. Retirement of a worker process and retirement of a camera connection each require their own evidence. [Failed Worker Recovery](README.md#failed-worker-recovery)

## Enrollment and Revisions

**Enrollment** is an operator registering the endpoint for `worker-a`. **Joining** is `a-first` asking to become the current worker for that node. The worker directory assigns an increasing number, a **revision**, to each change it records. An endpoint and a worker process each remember the revision of their latest change.

| Directory Revision | Recorded Change | A's Latest Endpoint Revision | A's Latest Process Revision |
| ---: | --- | ---: | ---: |
| 1 | The operator enrolls A at `10.0.0.4:5000`. | 1 | |
| 2 | The process `a-first` joins. | 1 | 2 |
| 3 | B's process joins using its configured identity. | 1 | 2 |
| 4 | The operator moves A to `10.0.0.9:5000`. | 4 | 2 |

At row 4, the operator sends **expected revision `1`** because `1` is the last change to A's endpoint. The new address is recorded at revision `4`. A delayed message still expecting `1` gets `STALE_REVISION`, so it cannot put A back at the old address. Initial enrollment supplies an explicit `0`, which means there is no prior enrollment. If the address-update reply is lost and a retry gets `STALE_REVISION`, read the directory to see which address was committed.

A **cursor** is a bookmark in that history. A peer that has read through row `3` asks for records after cursor `3`. Its **local roster** holds the endpoints and process states it has applied. Reapplying the same endpoint record at revision `4` returns `UNCHANGED`. A different address at revision `4` returns `CONFLICT`. The directory and roster check certificate-name uniqueness across their respective identities, ignoring ASCII case and a trailing dot. They keep the actual name for identity verification and reject wildcard enrollment names. The roster also rejects wildcard names in the bootstrap configuration. [Worker Directory](src/transport/worker_directory.hpp) · [Peer Membership](src/transport/peer_membership.hpp)

**Bootstrap** is the configuration workers start with. The operator starts the first processes from a configured roster and shard map. A later worker can start from **seeds**, a short list of configured peers with pinned certificate names. A seed confirms the new worker's enrollment through shard zero and returns the configuration the worker needs to find the replicas. The worker then reads the directory and joins. A voter still starts from its configured replica identity and durable data. [Dynamic Worker Enrollment](README.md#dynamic-worker-enrollment)

## Placement and Admission

A **logical source** is the input the host names, such as `camera-7`. The host maps different references to that camera to one `SourceId` when they describe the same upstream read. The camera can reconnect and keep that ID. Two independent inference requests can have distinct source IDs even when they use the same HTTP address.

A **session** is work the host wants to place together. Alice's viewer socket can be a session. A recorder can also be a session, with no incoming socket. `SessionId` names the work and `SessionGeneration` identifies a particular run. If Alice reconnects as generation `2` before generation `1` closes, B can hold both slots briefly. The old close then releases generation `1`.

**Source placement** counts assigned sources. If A owns `4` cameras and C owns `1`, a new camera normally goes to C if both can read it. The host supplies **eligibility**, the list of nodes allowed to do that work. Source rebalancing proposes a bounded set of changes using projected counts. It gives priority to sources requiring a replacement and avoids elective moves that would just reverse a one-source difference. The host coordinates the physical handoff before applying a safe move against the source revision. [Source Placement](src/transport/cluster_source_placement.hpp)

**Session placement** counts active sessions plus unexpired pending reservations. B can have many viewers even if it owns zero cameras. Patchbay filters eligible workers, checks their reported load, and proposes a destination with room. The count helper can prefer stream reuse at equal loads when the caller supplies that information, and uses node ID for any remaining tie. The destination makes the capacity decision using its own current count because another request may already have filled the space. Existing healthy sockets stay on their serving workers. New admissions and reconnects use current load. [Session Placement](src/session_placement.hpp)

Suppose B has a limit of `10`, with `9` active slots. Alice's request reaches the host's **ingress**, the application code that accepts her connection. The authority records a **booking** naming B's exact worker incarnation and a reservation ID. B checks the booking and puts aside one **reservation** on its local clock. It now counts `9` active plus `1` pending, so a competing request from Bob can get `FULL`. A fresh booking for Bob can consider C once B's refusal is recorded.

Alice's **ticket** is the information her host presents on the selected worker, including her cluster, session and generation, B's node and incarnation, and the reservation ID. The host redirects or proxies Alice to B using its application protocol. **Binding** uses the reservation once and changes the counts to `10` active plus `0` pending. The host retains the binding handle while it serves Alice. Closing it releases the active slot and its subscription state. Alice's host separately authorizes each source and representation she can receive. [Viewer Admission](README.md#viewer-admission) · [Client Admission API](include/patchbay/client_admission.hpp)

## Admission Retries

A **request ID** identifies Alice's admission request. A **reservation ID** identifies one attempt to book a specific destination for it. In peer mode the request's home shard remembers the original arguments and issued ticket. The session's home shard keeps the current booking for Alice's session generation. One request can need several destination attempts, with a new reservation ID for each definitive replacement.

| What Alice's Host Observes | What Happens Next |
| --- | --- |
| The reserve reply goes missing. | Retry the same request with the same arguments. Recover or inspect the original reservation at its exact destination. A retry keeps B's original deadline. |
| B reports `PENDING`. | The slot is held until bind, cancellation, or expiry. |
| B reports `BOUND`. | The reservation has already bound. B retains that outcome for the life of its worker process, even after this session closes. |
| The host cancels before bind. | B releases the pending slot. If bind won first, cancellation reports `ALREADY_BOUND` and the host closes the live binding when it finishes. |
| The original attempt is definitively `FULL`, `CANCELLED`, or `EXPIRED`. | The authority can use a fresh reservation ID for another attempt. B retains its original answer for retries to the old ID. |
| A lost reply is followed by `NO_RECORD`. | The original reserve could still be in flight. Keep reconciling the original key. |

**Reconciliation** means checking the existing operation until the host knows what happened. The issuer checks that B's reply names the expected process and exact booking key, and the authority applies a reply against the booking revision it read. A delayed `PENDING` observation cannot undo a recorded `BOUND` outcome. When Alice restarts her connection, a new session generation gives it its own bookkeeping. When B restarts, an old ticket still names the old worker incarnation. [Admission Recovery Examples](SOURCE-REFERENCE.md#client-admission-examples)

## Source Ownership

Before anybody can watch `camera-7`, the host registers it using a **catalog reference** that identifies the camera in its own inventory. Directory reads can expose that reference. Keep the camera URL credentials in the host's catalog or credential store. The host also supplies a **source acquisition adapter**, which is the code that opens a connection to the camera, closes it, or checks what happened to it.

| Term | What It Names |
| --- | --- |
| **Assignment** | A's intended responsibility for `camera-7`, including A's exact worker incarnation. |
| **Ownership Generation** | The version of that ownership. When C takes over, it gets a newer generation. |
| **Grant** | The authority's permission for that exact owner and generation to acquire the source. Each source has at most one current grant. |
| **Upstream Attempt** | One authorized try to open the camera. It has an attempt ID. A retry or inspection of that try refers to the same ID. |
| **Observation** | What the adapter reports about the attempt, such as ready, in progress, confirmed inactive, or unknown. |
| **Stream Instance** | The successful open the viewers can pull from. A reconnect produces a new stream instance even under the same ownership generation. |

A source's **revision** identifies its current coordination record. When A dispatches an adapter operation, it carries the revision captured at dispatch. If an older inspection says the camera connection is inactive after a newer open has started, that older result cannot clear the newer attempt. A current ready observation lets the serving worker resolve a **route**, which says whether the stream is local, served by a peer, or currently unavailable. The code checks the exact attempt and revision before publishing readiness. [Source Adapter Contracts](SOURCE-REFERENCE.md#source-acquisition-adapter)

## Source Recovery

Suppose A has to hand the camera off to C. Patchbay withdraws the route while the old attempt retires. The host asks the adapter to close or inspect that exact attempt. When the adapter confirms inactivity, the authority can give C a new ownership generation and authorize a fresh open. If the old outcome remains unknown, the source stays unavailable while the host reconciles it. A network outage can isolate A from the other workers while its camera connection is still alive.

Alice can stay on B throughout. When C reports a new stream ready, B resolves `camera-7` again and asks C for the new stream. Video produced in the gap can be lost. For removal, Patchbay also withdraws the route immediately. If an attempt is outstanding, `removal_pending` keeps the old attempt visible until inactivity is confirmed. The resulting **tombstone** tells directory readers the source was removed. A **source directory cursor** tracks read progress separately for each shard. [Source Ownership and Recovery](README.md#source-ownership-and-recovery)

## Subscriptions and Relays

A **subscription** says which source and representation a session is allowed to receive. A **representation** identifies the shareable form of the output. Blurred and unblurred video use different representation keys. The host sends the full authorized list for a bound session, and a subscription revision lets Patchbay reject an older list that arrives late.

B gets a **local route** if it already owns the current stream. If A owns it, B gets a **remote route** and can ask A for a relay. The relay key includes the exact stream instance, representation, and receiving worker process. This is why Alice and Bob on B can share one transfer, while a viewer on C requires a separate transfer. A reconnect at the camera or a restart at B changes the relay key. A checks the current route and the host's authorization before supplying the reader. [Relay Key](src/peer_feed_key.hpp) · [Relay Access](src/peer_relay_access.hpp)

The **relay reader** supplies chunks from A's existing stream. On B, the **relay pool** shares one remote read across matching subscriptions and gives each local subscriber a bounded queue. A chunk can be up to `64 KiB`, and the default queue holds `32` chunks per subscriber. A timed read can return `RECEIVING` with no chunk if the queue is still empty. If Alice's queue fills, her read reports `OVERRUN` and Bob can keep reading. Closing Alice's subscription frees her queue. Once Bob closes the last subscription, the pool cancels the remote read. The host's reader must respond to cancellation even when waiting for data. Resolve the current route before reopening a terminal relay. The host supplies any durable retention or playback that its clients need. [Relay Pool](src/transport/peer_relay_pool.cpp) · [Cluster Relay API](include/patchbay/cluster.hpp)

## Authority and Quorum

An **authority** is responsible for ordering decisions about a record. If two ingresses try to place the same generation of Alice's connection, the authority chooses one current booking. The destination then decides whether it still has space. A **voter** runs a copy, or **replica**, of the authority and helps agree on decisions. The same node can host a voter and serve as a worker. Draining the worker can leave its voter running.

In **coordinator mode**, one authority group orders the cluster's decisions. In **peer mode**, several groups can order decisions for different parts of the state. Each part is a **shard**. The **home shard** of a key comes from the configured shard map. Sources, sessions, and admission requests use separate key namespaces. Shard zero holds worker membership. Either mode can relay bytes directly between A and B. [Shard Map](src/peer_shard_map.hpp)

Patchbay uses **Raft** for agreement. A shard elects a **leader** for a numbered **term**. With three voters, the leader needs two voters for a **quorum**, the majority that lets the group commit new decisions. A **commit** fixes a command's place in the agreed history. **Apply** runs that command against the state so reads can use its result. The authority confirms leadership through a current-term barrier for maintenance, and authoritative reads go through the log. A shard that loses its majority cannot confirm new changes. Other shards with reachable majorities can still decide their own records. [Raft Runtime](src/transport/peer_raft_node.cpp)

A voter replacement starts as a **learner**. It catches up on the shard's history before a committed change gives it a vote. The current runtime chooses those spares from the bootstrap roster. The operator can transfer leadership before removing the old leader. Use the same durable replica identity and data directory when restarting a voter. A voter identity belongs to that replica's history, while a worker uses a fresh incarnation on each process start. [Voter Replacement](README.md#voter-replacement)

## Logs and Snapshots

The Raft **log** records entries in order. An **index** is a position in that log. A worker-directory revision counts directory changes, so an authoritative read can advance the Raft log without adding a worker-directory entry. A **state machine** turns the ordered commands into the current bookings, source records, and membership. It also keeps information needed for retries, such as the prior outcome for a request.

Voters use SQLite to keep their log, vote, configuration, and snapshots across a restart. A **snapshot** saves the applied authority state through a known log index. A lagging replica can install it and then apply later entries. **Compaction** lets Raft discard old log entries covered by a saved snapshot. The snapshot still carries retained decisions and directory history that the state machine needs. A destination's local reservation slots and live sockets belong to its worker process and follow that process's lifecycle. [Snapshot Implementation](src/transport/nuraft_booking_machine.hpp) · [Replica Storage](src/transport/raft_sqlite_storage.cpp)

## Peer Transport

An **RPC**, or remote procedure call, is one worker asking another process to perform an operation. In this repo **gRPC** carries those calls and the streaming relay. **Protobuf** defines the messages, such as a reservation key or source observation. The build generates C++ bindings from the checked-in `.proto` schema. Control messages carry decisions and acknowledgements. The relay stream carries the application's bytes. [Peer Schema](src/transport/peer_control.proto)

Suppose B has already asked A for a load report when A's address changes. Once B has applied the change, its next call looks up A's new address. The call in flight holds a shared pointer to its old dialer until it returns. It can still time out if the old address stops responding. For a reservation, B then reconciles the original booking. If A also hosts a voter, the authority calls use its configured replica address. [Peer Control Node](src/transport/peer_control_node.cpp)

Peers use **mutual TLS** so both sides present certificates. The listener and dialer require TLS `1.3` or later. The peer service checks the certificate name against the claimed node and also checks the cluster, mode, protocol version, and relevant process incarnation. A Raft exchange checks the configured voter and shard. `Hello` can identify an endpoint before a worker joins. The join decision then determines whether that process can receive work. The host supplies client authentication and subscription authorization. The security review records the remaining work on delegation between trusted peers and limits for retained state. [Peer Identity](src/transport/peer_identity.hpp) · [Security Review](SECURITY-REVIEW.md)

Three connections matter when deploying the camera example. A needs a route to the camera, B needs a route to A's peer listener, and Alice needs a route to the application port that serves her socket. If ingress redirects Alice to B, her client must be able to reach B's application port. If ingress proxies the connection, the proxy needs that route. The peer network also carries the voters' traffic. A **DMZ** is a separately controlled network segment. A routed private network can connect peer ports in different DMZs while their firewalls still control client and source access. [Linux Deployment](DEPLOYMENT.md)

## Runtime Settings

| Setting or Limit | Effect in the Camera Example |
| --- | --- |
| `NodeRegistration::session_limit` | B's maximum number of bound sessions plus pending slots. Set it explicitly for a worker that serves viewers. The default is `0`. |
| `reservation_lifetime` | The duration B holds an unbound reservation. The default is `30 s`, measured using B's elapsed-time clock. |
| `ClusterOptions::rpc_timeout` | The timeout used for a peer RPC. The default is `2 s`. If B's reply arrives late, the reservation can still exist under its original lifetime. |
| `ClusterOptions::relay_queue_chunks` | How far a subscriber can fall behind the remote read. The default is `32` queued chunks per subscriber. A single chunk can carry at most `64 KiB`. |
| Worker and source directory pages | A long catch-up read can return its changes in batches. Worker pages carry up to `128` records. Source pages carry up to `64` entries and use a byte budget. The next page starts from the returned cursor. |
| Voter storage mode | `CREATE` provisions new durable replica data. `REOPEN` opens that replica's existing data after a restart. An ordinary worker needs voter storage only when it also runs a replica. |

When the host shuts down B, it closes Alice's relay and session handles before it destroys the networked runtime. The binding handle releases the session's accounting and subscription state. The host closes the application socket and its own media objects. [Core Options](include/patchbay/core.hpp) · [Cluster Options](include/patchbay/cluster.hpp)

## Build and Examples

Use `patchbay::patchbay` for the **in-memory core**. You can model A and B inside one process and exercise placement, lifecycle and relay demand with your own objects. Use the optional `patchbay::cluster` component for real peer listeners, distributed authority, and relayed bytes between processes. The in-memory core uses the C++ toolchain. The networked build adds gRPC and Protobuf for messages, NuRaft for agreement, and SQLite for durable replica storage. CMake installs named targets that another project can find with `find_package`. [Build Dependencies](DEPENDENCIES.md) · [Networked Runtime](README.md#networked-runtime)

The **telemetry example** puts a simulated sensor on `field` and runs a terminal dashboard and CSV recorder on `collector`. Each job uses its own slot. They share one declared relay demand for the same readings. Both workers live in one process and the host hands them the sample locally. The **chat example** uses real sockets and the installed cluster library. A user's publisher connection and viewer connection can land on different workers, just as the camera owner and Alice's viewer worker can. [Telemetry Example](examples/telemetry/README.md) · [Chat Example](examples/chat/README.md)

An **ABI**, or application binary interface, is how compiled software exchanges values and calls functions. The proposed C ABI will give Python, Rust, and Java wrappers a common entry point to the C++ engine. An **opaque handle** will identify an object such as a session while the library retains its layout. The binding work will specify who releases each handle or buffer, how errors cross languages, and when callbacks can be stopped. [Language Bindings Roadmap](README.md#language-bindings)

## Testing and Measurements

The in-memory admission test exercises the public API. It can make Alice and Bob compete for one remaining slot without opening sockets. The transport tests start separate processes in Docker Compose and use disposable certificates, so a test can observe what happens when Alice's reserve reply arrives after the caller's deadline. The Raft probe can also isolate voters through controlled links to test leader replacement, a shard losing quorum, snapshot catch-up, and restart. The chat scenarios exercise application sockets, shared relays, and source handoff. [Test Source Map](SOURCE-REFERENCE.md#source-tree) · [Transport Test Commands](README.md#containerized-transport-tests)

A **benchmark** measures cost under a stated workload. In an admission test, **throughput** is the number of completed operations per second. **p99 latency** is the time such that about 99 of every 100 measured operations finish within it. **Peak RSS** is the largest resident memory the process used during the run. A million in-memory binding objects and a run holding TCP viewers measure different workloads. The published cluster measurements used containers on one Linux host with storage on tmpfs, a RAM-backed filesystem. They include the transport and replication costs exercised there. Physical network capacity, deployment disk latency, and cross-site failure behavior have their own qualification requirements. [Benchmarks](BENCHMARKS.md)

## API and Source Map

The source reference pairs the exact C++ types and implementation files with the operations they perform. Use it to find the checks for a lost ticket, an old source observation, a full relay queue, or a roster update. [API and Source Reference](SOURCE-REFERENCE.md)
