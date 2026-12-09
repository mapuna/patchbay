# Patchbay

Patchbay helps a C++20 application distribute live streams across workers. It decides which worker reads an upstream source, which worker serves a client or sink, and how to get each subscribed stream to that worker. You keep your application's protocols, authentication, source credentials, and processing code.

Follow one camera and two viewers from worker startup through admission, shared delivery, and recovery. The guide explains what Patchbay records at each step and what happens when a reply arrives late. [How Patchbay Works](GUIDE.md)

## Use Cases

You can use source placement when workers need to divide responsibility for upstream reads or reconcile an open during handoff. You can use session admission on its own when each connection or host-started job needs a capacity slot on an eligible worker. When those sessions subscribe to live data from other workers, compatible subscriptions on the same receiving worker can share a relay.

| Application | Source | Client Session or Sink |
| --- | --- | --- |
| Live audio and video | Camera, microphone, screen share, broadcast input | Call participant, viewer, recorder, rebroadcast output |
| Industrial and building telemetry | Equipment gateway, temperature sensor, energy meter | Operator dashboard, alarm evaluator, historian writer |
| Fleet and logistics tracking | Vehicle location feed, shipment scan feed | Dispatch console, geofence monitor, reporting job |
| Scientific instruments and field monitoring | Weather station, telescope, data acquisition device | Live plot, instrument console, recording job |
| Observability | Log tail, metrics stream, trace export | Live console, alert processor, archive writer |
| AI inference and processing | Token or result stream from one inference request | Browser, tool client, downstream processing stage |
| Job and build monitoring | Build log, test runner output, simulation progress | Terminal, status page, log recorder |
| Chat and collaboration | Publisher feed, document presence or cursor updates | Participants, live preview, moderation console |
| Games and interactive simulations | Match events, simulation state, spectator feed | Spectator connection, broadcast overlay, replay recorder |
| Live market and sports data | Quote feed, score feed, play-by-play events | Live board, subscriber connection, historical capture |
| Live data integration | Database change feed, broker subscription, application event stream | Cache updater, search indexer, live dashboard |
| Notification and live API delivery | Application events, status updates, public alerts | WebSocket or SSE client, outbound delivery job |

A source ID identifies one logical upstream read. For example, two independent inference requests can use the same endpoint and have different source IDs. A session identifies work the host places as a unit. A CSV recorder can hold a session slot without accepting a client connection. The host decides who can subscribe and which outputs can share bytes. The cluster runtime forwards live payloads. Use host-managed storage and checkpoints when a recorder or downstream consumer needs retention, replay, or delivery guarantees across reconnects.

### Anonymous Chat Design

The optional private client in chat example 0.6.0 gives each invited device a random publisher alias, a live viewer connection, and keys for its own rooms and direct messages. Four devices can share the same delivery group while one room includes devices 1, 2, and 3 and another includes devices 2 and 4. Every device follows the same publisher aliases regardless of which room it opens. [Private Chat Setup](examples/chat/README.md#private-chat)

A sender in a room encrypts and signs each message once. The other members open the same ciphertext, and Patchbay can share a relay among viewers on one worker. Each sender advances its own Megolm-style message-key chain and signs with ML-DSA-65 so that another member with the same chain key cannot sign on the sender's behalf. Direct messages use a pairwise ratchet with two moving parts. Each message advances a symmetric key chain, and alternating replies use fresh ML-KEM-768 exchanges to renew the root key. A trusted offline provisioner creates the initial keys and can issue fresh invitations to change the roster. [Megolm Group Ratchet](https://spec.matrix.org/latest/olm-megolm/megolm/) · [ML-KEM Standard](https://csrc.nist.gov/pubs/fips/203/final) · [ML-DSA Standard](https://csrc.nist.gov/pubs/fips/204/final)

Every connected device sends a fixed-size encrypted or cover slot four times per second. The cluster sees which connection published a slot and delivers it to the common group. The room or recipient and the ratchet header are inside the encryption. This conceals conversation labels from a passively observing cluster while multiple rooms share a delivery group. If the delivery group and a room have the same roster, the common subscriptions reveal that roster. Active interference and colluding or compromised clients fall outside this privacy model. [Privacy Scope](examples/chat/README.md#privacy-scope)

In the direct LAN mode, the origin and workers see client network addresses. With the split entry and gateway, the entry sees the client's network address and forwards an encrypted stream to the gateway. The origin and workers see the gateway's network address. The gateway handles worker placement and viewer recovery without sending a worker address or identity to the terminal. The entry and gateway need separate operators for this privacy boundary. An observer who sees both links can still correlate traffic timing. [Network Anonymity and Hidden Workers](examples/chat/README.md#network-anonymity-and-hidden-workers)

In mixnet mode, each upload takes a random route through two Patchbay forwarding peers. The peers delay packets and fill unused send opportunities with cover. All terminals receive the same signed feed, so a one-to-one message has no recipient-specific download. This mode uses a separate optional library. [Anonymity Extension](ANONYMITY.md) · [Chat Mix Setup](examples/chat/README.md#mixnet-setup)

The private client uses versioned invitations and a Patchbay-specific ratchet format. The Linux example includes tests for room delivery, forged and replayed frames, removal after reprovisioning, direct messages, and viewer reconnect. The protocol needs independent cryptographic review before use for sensitive conversations. Android BLE and performance benchmarking remain separate work. [Chat Ratchet Tests](examples/chat/chat_ratchet_test.cpp) · [Private Chat Compose Tests](examples/chat/run_private_demo.py)

## Independent Source and Session Placement

Suppose a video service reads one camera. Sending every viewer to the camera's worker concentrates viewer traffic there. Opening another camera connection on every serving worker uses more of the camera's connection capacity. Patchbay places the read on one worker and lets other workers serve the viewers from shared relays.

```mermaid
flowchart LR
    accTitle: One Camera Read and Two Relays
    accDescr: Worker A reads one camera connection. It relays one copy to worker B for two viewers and one copy to worker C for two more viewers.

    camera["Camera"] -->|"1 upstream stream"| owner["Worker A<br/>Owns the camera"]
    owner -->|"1 peer relay"| worker_b["Worker B<br/>Serves viewers"]
    owner -->|"1 peer relay"| worker_c["Worker C<br/>Serves viewers"]
    worker_b -->|"2 client streams"| viewers_b(["Alice and Bob"])
    worker_c -->|"2 client streams"| viewers_c(["Carol and Dan"])
```

The arrows show video flow. Worker A opens the camera connection. Workers B and C each receive one copy of the same authorized representation and deliver it to their own viewers. A worker can own a different source while it serves viewers for this one.

### Relay Copy Counts

_For one camera with viewers spread across the same two receiving workers, the bars count a separate inter-worker copy per viewer. The line counts one shared copy per receiving worker. At 16 viewers, the counts are 16 and 2. Each viewer still gets its own delivery stream._

```mermaid
xychart-beta
    title "Relay Copies for One Camera"
    x-axis "Viewers across workers B and C" ["2", "4", "8", "16"]
    y-axis "Inter-worker stream copies" 0 --> 18
    bar [2, 4, 8, 16]
    line [2, 2, 2, 2]
```

This example counts copies of a single shareable representation. Viewers who need different outputs, such as blurred and full video, can require separate relays. Adding a receiving worker can also add a relay.

A load balancer can spread connections, a broker can fan out messages, and a consensus store can record ownership. Patchbay connects those decisions to the lifetime of an external source attempt and to a reservation at a particular serving process. It can distinguish a current stream from bytes left over from a replaced upstream, and a current connection from a delayed close for an earlier session generation.

## Design and Guarantees

| Decision | Patchbay | Embedding Application |
| --- | --- | --- |
| Where to read a source | Records an assignment, authorizes an exact attempt, and publishes a route for a confirmed stream instance. | Resolves the source, opens it, observes its state, and supplies evidence that the exact previous attempt has stopped. |
| Where to serve a client or sink | Applies eligibility and capacity, reserves a destination slot, and binds it once for that session generation. | Authenticates the client, directs or proxies it to the destination, and runs the socket or job. |
| How to forward a stream | Resolves local and remote routes. Compatible viewers on one worker can share one peer relay with bounded subscriber queues. | Authorizes each source and representation, supplies the payload reader, and sends the authorized output to the client. |

Start with the in-memory core to integrate these lifecycles in one process. The Linux cluster component adds mutual TLS, gRPC control and relays, and replicated authority using NuRaft and SQLite. Coordinator mode uses one Raft group. Peer mode maps source and session keys to configured home shards, each with its own replicated authority. Both modes balance source counts and session counts. Bandwidth, transcoding cost, and client egress are outside the 0.4.0 placement policy.

Serving workers can join independently of each shard's voting membership. A replica may vote from bootstrap or through a committed membership change. This lets deployments add serving capacity while keeping the same quorum size.

Patchbay keeps one current authority grant per source. An isolated worker can still hold a physical upstream connection. Patchbay needs the host adapter's evidence that the previous attempt is inactive before normal reassignment can proceed. Relay delivery is live. The host implements replay or durable message retention if its application needs them.

## Host Integration

1. Link `patchbay::patchbay` for the in-memory core, or enable and install `patchbay::cluster` for multiple nodes. [Build and installation](#build-and-installation)
2. Give sources stable IDs and nonsecret catalog references. Implement the acquisition adapter with your existing protocol client and report the observed state of each open or retirement attempt.
3. At ingress, authenticate the client and request admission with its session ID, generation, and eligible workers. Present the ticket at the selected worker and retain the binding for the life of the socket or job.
4. Supply the complete set of authorized subscriptions. For each target, use a local reader or the current peer relay and keep the resulting handle while the subscription is active.

### Standalone Examples

- The sensor telemetry example assigns a temperature reader to one logical worker and runs a dashboard and CSV recorder on another. Run it in one process with the installed in-memory core. [Telemetry example](examples/telemetry/README.md)
- The text chat uses the installed cluster package to show separate publisher and viewer placement, shared relays, reconnects, and source handoff in both cluster modes over IPv4 or IPv6. [Chat example](examples/chat/README.md) · [Linux deployment](DEPLOYMENT.md)

### Viewer Admission

Alice connects to the host's ingress, which books a slot on worker B. Worker A already owns the camera. The authority in the diagram is a role inside the Patchbay cluster. The host handles authentication, the redirect, and video delivery.

```mermaid
sequenceDiagram
    accTitle: Viewer Admission and Relay
    accDescr: The ingress records a booking and reserves capacity on worker B before redirecting Alice there. Worker B binds her session, checks her access, and obtains the stream from worker A as needed.
    actor viewer as Alice
    participant ingress as Host ingress
    participant authority as Patchbay authority
    participant worker_b as Worker B
    participant owner as Worker A

    viewer->>ingress: Connect and authenticate
    ingress->>authority: Commit a booking for worker B
    authority-->>ingress: Booking committed
    ingress->>worker_b: Reserve the booked slot
    worker_b-->>ingress: Slot reserved
    ingress->>authority: Record the reservation outcome
    ingress-->>viewer: Direct Alice to worker B with a ticket
    viewer->>worker_b: Present the ticket
    Note over worker_b: Bind the slot<br/>Authorize the subscription
    opt Worker B needs a relay
        worker_b->>owner: Request the current camera stream
        owner-->>worker_b: Relay live video
    end
    worker_b-->>viewer: Deliver live video
```

A ticket holds a slot at the chosen worker. The host still decides which sources and representations Alice may receive.

### In-Memory Admission Example

This is the in-memory admission sequence for an authenticated session that the host has already accepted. In the cluster version the host presents the same ticket to the selected worker's admission interface. Keep the binding alive for the duration of the connection or sink job.

```cpp
#include <patchbay/core.hpp>

int main() {
    using namespace patchbay;
    InMemoryCore core({.cluster_id = "camera-demo"});
    const NodeId worker{.value = "worker-a"};
    const NodeIncarnation process{.value = "first-process"};
    if (core.join_node({.cluster_id = "camera-demo", .node_id = worker,
                        .incarnation = process, .session_limit = 100}) !=
        CoreStatus::APPLIED) {
        return 1;
    }

    auto admission = core.client_admission(worker, process);
    const SessionAdmissionRequest request{
        .request_id = "join-alice",
        .connection = {.session_id = {.value = "alice"},
                       .generation = {.value = 1}}};
    const auto result = admission->reserve_session(request);
    const auto* ticket = std::get_if<SessionAdmissionTicket>(&result);
    if (!ticket) {
        return 1;
    }
    auto binding = admission->prepare_connection(request.connection);
    if (!binding || binding->bind_session(*ticket) != SessionBindResult::BOUND) {
        return 1;
    }
    // the host serves authorized subscriptions while the binding is alive.
    binding->close_session();
}
```

## Related Projects

The projects below cover parts of the same problem. Among the projects reviewed, none documents the combination of an embeddable, protocol-independent C++ placement API, external source-attempt reconciliation, destination admission, and shareable peer relays. A host can compose these responsibilities from separate components if it already owns the integration code.

| Project or Approach | What It Provides | What the Application Would Still Implement |
| --- | --- | --- |
| MediaMTX | A deployable media server with origin and read-replica topologies. [Scalability guide](https://mediamtx.org/docs/features/scalability) | Ownership and retirement of an external source attempt, and destination tickets for the application's own sessions. |
| mediasoup | RTP forwarding through producers, consumers, and routers in C++ workers exposed through its Node.js API. [Scalability guide](https://mediasoup.org/documentation/v3/scalability/) | Cross-host signaling, placement and admission policy, and acquisition of sources outside its RTP model. |
| LiveKit self-hosted | Distributed WebRTC room placement and client signaling. Its self-hosted guide places each room on one node. [Distributed deployment](https://docs.livekit.io/transport/self-hosting/distributed/) | Independent placement of arbitrary host sources and sink sessions outside that room model. |
| NATS, a load balancer, and host code | NATS supplies pub/sub and JetStream KV supplies conditional metadata updates. The load balancer can direct incoming connections. [JetStream KV](https://docs.nats.io/learn/key-value/) | The binding between metadata, exclusive source-attempt recovery at the origin, destination reservation, and which viewers can share each forwarded representation. |

## Host Ingress and Cluster Identity

The embedding application accepts publishers and clients, authenticates them, and opens upstream connections through its own adapters. Patchbay coordinates where to read a logical source and where to serve a client session. The application uses the selected destination to open, accept, redirect, or proxy the connection through its own protocol.

`cluster_id` is an opaque identifier for inter-node messages and reservation tickets. Provision a unique value such as a UUID once per cluster, configure each member with that value, and keep it across node restarts. A display name, public hostname, and client ingress address belong to the embedding application or deployment.

For example, staging and production can both have a `node-b`. If a staging reservation ticket reaches production, Patchbay rejects it because its cluster ID names staging, even if the other reservation fields match.

## In-Memory Core

Use `patchbay::InMemoryCore` from `<patchbay/core.hpp>` to run the placement and admission protocol inside one process. The host owns source and sink lifecycles, supplies verified node identities, and authorizes each requested source and representation. A node's configured session limit applies to active sessions plus unexpired reservations. Source placement uses a separate count of assigned sources.

1. Join a node with its cluster, coordination mode, stable node ID, and current process incarnation. Use `read_node()` to check its source, active-session, and reservation counts. Draining excludes it from new placements. It can leave once its assignments, active sessions, and pending reservations are gone.
2. Obtain a `ClientSessionAdmission` from `client_admission()`. Reserve with a request ID and a session ID and generation. Supply an eligible-node list to limit where the work can run. Present the cluster-scoped ticket to a binding handle at the selected node. Call `cancel_session()` if the host abandons the ticket before bind. Close or destroy a bound handle to release capacity when the host ends the session. A replacement gets a new generation, so a delayed close releases only the earlier session's slot.
3. Register a source using a nonsecret catalog reference the host can resolve. Patchbay exposes that reference as `SourceSnapshot::definition` in source and directory reads. Use `place_source()` with the eligible nodes, authorize an attempt, and pass it through the host adapter with `dispatch_source_acquisition()`. Pass its returned observation directly to `record_observation()`. It carries the revision at which the adapter was called. A current ready result makes the stream available. Read the source directory with its last cursor to find changed records, including removals.
4. For a bound session, use `set_subscriptions()` to replace its authorized set and `read_subscriptions()` to check each current route. A node serving two clients that request the same remote stream and representation gets one relay demand with two subscribers. The owner can use `peer_relay_allowed()` with the verified receiving process, current stream, and requested representation.
5. To hand a source off, call `begin_retirement()` to withdraw the current route and dispatch retirement for that attempt. Record confirmed inactivity before placing the source on a replacement node. The replacement gets a new ownership generation and its upstream open gets a fresh attempt ID and stream instance ID. Existing client sockets stay on their serving nodes. New admissions and reconnects use the latest counts.
6. To remove a source, call `remove_source()` to withdraw its route. If an attempt is outstanding, the record shows `removal_pending` and retains the attempt for the host to retire or inspect. A current observation of confirmed inactivity finishes removal. The host continues to own its catalog entry.

The in-memory core accepts both coordination-mode configurations and keeps its state for the life of the core. The optional peer runtime handles distributed session admission and live peer relays. The in-memory core still supplies the source placement and acquisition model. An unresolved upstream outcome keeps the current attempt fenced until the adapter can establish inactivity.

## API Terminology

Start with worker names, running processes, and the revisions that track changes to their records. The reference gives the corresponding C++ types, reservation recovery examples, and source-adapter contracts. [Worker Identity](GUIDE.md#worker-identity) · [Enrollment and Revisions](GUIDE.md#enrollment-and-revisions) · [API Reference](SOURCE-REFERENCE.md#api-terminology)

## Source Ownership and Recovery

An isolated worker may still be reading the camera. During handoff, Patchbay withdraws the current route and waits for the host adapter to confirm that the exact upstream attempt has ended.

```mermaid
flowchart LR
    accTitle: Camera Handoff After a Failure
    accDescr: During handoff the camera route is unavailable while the old upstream attempt is uncertain. After the host confirms the attempt is inactive, worker C can open the camera and worker B can relay from it.

    handoff["Withdraw the camera route"]
    evidence{"Old attempt<br/>confirmed inactive?"}
    waiting["Inspect or retire<br/>the old attempt"]
    replacement["Assign camera to C<br/>C opens and reports ready"]
    handoff --> evidence
    evidence -->|"Unknown"| waiting
    waiting -.->|"Check again"| evidence
    evidence -->|"Confirmed"| replacement
    replacement --> delivery["B relays from C"]
```

Alice can stay connected to worker B while the upstream route changes. Worker C can serve its own viewers from the camera directly. Video produced during the interruption may be lost.

## Coordination and Placement

The first iteration balances assigned source counts and session load independently. In `coordinator` mode, one logical coordinator orders placement changes. In `peer` mode, peers propose placements and each source or session record has a replicated authority in its assigned shard. Both modes require TLS 1.3 or later on every connection between nodes, including consensus and stream relays. A later policy will account for bandwidth and compute, including the traffic added or removed when a move changes which nodes receive a relay.

The existing streaming core will use the library through its own adapters. The standalone text chat example embeds the installed public interface in both modes. Each user's outgoing messages and receiving subscriptions can be placed on different workers. [Text chat example](examples/chat/README.md)

The transport probes and chat example each have a Docker Compose suite.

For Linux deployments, configure the host application and peer connections for one LAN or a routed network across separate DMZs. The chat guide includes commands for an arbitrary worker roster and the port requirements for direct admission tickets. [Patchbay deployment](DEPLOYMENT.md) · [Chat on multiple Linux hosts](examples/chat/README.md#multiple-linux-hosts)

## Source Reference

The source reference maps the public headers, runtime implementation, and probes to their responsibilities. [Source reference](SOURCE-REFERENCE.md)

## Performance and Security

The Linux benchmark covers in-memory admission and a separate TCP and Raft workload. The security review explains the host and peer trust boundaries, the shutdown hardening, and the remaining authorization work. [Benchmarks](BENCHMARKS.md) · [Security review](SECURITY-REVIEW.md)

## Build and Installation

Follow the Linux setup and install commands. [Build Dependencies](DEPENDENCIES.md)

Set `CMAKE_PREFIX_PATH` to the resulting install directory when configuring the host. The CMake target `patchbay::patchbay` links the static library, supplies the public include directory, and requires C++20 for code that uses it.

```cmake
find_package(patchbay 0.4.0 EXACT CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE patchbay::patchbay)
```

Set `PATCHBAY_BUILD_TESTS=ON` when configuring Patchbay to enable the admission regression suite. Build the project and use `ctest --test-dir build --output-on-failure` to run it from the source directory.

Set `PATCHBAY_BUILD_ANONYMITY=ON` to build the optional `patchbay::anonymity` target. It supplies encrypted per-hop packets, bounded mixing queues and independent per-link send clocks. [Anonymity Extension](ANONYMITY.md)

### Networked Runtime

Set `PATCHBAY_BUILD_TRANSPORT=ON` to compile the private `patchbay_peer_transport` target with the main build. The standalone probes build that same target. Both entry points support compatible OS packages, a project vcpkg manifest, or preinstalled packages in a centralized vcpkg checkout. [Transport build dependencies](DEPENDENCIES.md#transport-dependencies)

```sh
cmake -S tests/transport -B build/probe-native
cmake --build build/probe-native --config Release
```

Set `PATCHBAY_BUILD_PEER_RAFT=ON` to build and install the networked library. Hosts can use it through `<patchbay/cluster.hpp>` and select either startup mode through `ClusterOptions::local.mode`. The default build provides `patchbay::patchbay` and the in-memory API.

Patchbay 0.4.0 targets Linux. Windows and macOS are deferred to a later release.

```cmake
find_package(patchbay 0.4.0 EXACT CONFIG REQUIRED COMPONENTS cluster)
target_link_libraries(my_app PRIVATE patchbay::cluster)
```

Give every process the same cluster ID, endpoints and TLS names, ordered shard map, and replica IDs and incarnations. In coordinator mode use one shard. In peer mode each source and session has a fixed home shard. A worker can also host a voter. Provision each voter's persistent directory with `ClusterStorage::CREATE` once and use `ClusterStorage::REOPEN` when opening the same replica data again. Keep the endpoint's voter incarnation with the durable replica and give each worker process a fresh `NodeRegistration::incarnation`. A host without a replica needs no replica directory. Call `join_node()` when the worker starts and retry until quorum accepts it. `drain_node()` closes new local admissions. `leave_node()` waits for the host to move or remove sources and finish all local sessions and reservations.

If A accepts Carol, the session authority records a reservation for B. B checks its own active and pending counts and replies before A gets a ticket. The host redirects or proxies Carol to B, where a binding consumes the same reservation that B counted. Retry the original admission request to recover the reservation or its recorded bind.

For a camera, register its nonsecret catalog reference, choose an eligible owner by assigned source count, then submit that exact owner and the source revision. Keep the owner and the request ID when retrying. The owner commits a dispatch revision before calling its `SourceAcquisitionAdapter`. Record the returned observation with that revision. If the host gets an indeterminate result, keep the original attempt and reconcile it with the adapter. A planned handoff withdraws the route and waits for evidence that the old attempt is inactive before replacing the assignment. After a join or drain, `plan_source_placements()` proposes a bounded batch. The host supplies eligibility and applies each proposal against its source revision after any required retirement.

After B binds Alice and Bob, B supplies each session's authorized targets through `set_subscriptions()`. The owner supplies a `ClusterRelayReader` for the exact camera stream and representation. B shares one remote read between the subscriptions, and `read_peer_demand()` reports two subscribers to that stream and representation. Closing Alice's handle leaves Bob's active. A subscriber that fills its queue sees `OVERRUN`. After a terminal relay result, resolve the current route again before opening a replacement handle. A relay chunk may contain up to 64 KiB.

`read_source_directory()` returns current source records and a cursor per shard. Pass that cursor back to collect changed records, including tombstones. Each shard is read independently. A retryable source mutation may return `OUTCOME_UNKNOWN` if the runtime cannot confirm the decision. Reissue the same request ID, revision, and arguments to recover the result. The host owns callbacks and closes admission, binding, and relay handles before destroying the runtime.

### Failed Worker Recovery

Once the host has confirmed that the old process stopped, call `retire_failed_worker()` on the shard-zero leader with its stable node ID, exact old worker incarnation, and a nonsecret reference to the evidence. A replacement process can then join with a fresh worker incarnation. The authority remembers retired incarnations across restart. If Alice's serving process crashed, reconnect her under a new session generation. If the failed worker owned a camera, reconcile its original attempt through the host adapter and record confirmed inactivity before moving its assignment. Process exit alone leaves the state at the origin unknown.

### Voter Replacement

List spare replica identities in the initial shard map with `ClusterVoter::standby = true`. Start the selected spare with its own persistent data before running `add_voter()` on the shard leader. NuRaft catches it up as a nonvoting member, then commits its promotion. Use `read_local_authority()` on the quorum-confirmed leader to observe the committed configuration. Retry `BUSY` while a change is in progress. After the spare is voting, call `remove_voter()` for the old member. If the old member is the leader, call `transfer_leadership()` first and wait for the successor to report the current authority. Serialize maintenance for a shard. Each standby identity is provisioned once and remains bound to its own durable history. An exhausted standby list requires a new deployment plan.

The host decides when to run the count planner and carries out its proposed handoffs. Bandwidth- and compute-aware placement belongs to the next iteration.

### Dynamic Worker Enrollment

On the local shard-zero leader, call `enroll_worker(endpoint, 0)` with the worker's stable node ID, advertised address, and TLS certificate DNS name. The call returns the enrollment revision. To change the address, pass the current revision and the same certificate name. Read `read_worker_enrollment(node)` to confirm the committed endpoint after a lost reply. The remote `SubmitBooking` RPC rejects operator enrollment commands.

Start the enrolled worker with its cluster ID, mode, fresh process incarnation, local listener, and TLS credentials. Set `ClusterOptions::seeds` to its trusted contacts and leave `endpoints`, `shards`, and the replica storage directory empty. Each seed entry names the expected node, dial address, and certificate DNS name. The constructor tries those contacts in order and throws if none confirms enrollment. Once constructed, call `join_node()` and retry `UNAVAILABLE` while peers catch up. The seed confirms the directory with shard zero before returning bootstrap metadata. The worker then reads the ordered directory and applies endpoint and lifecycle records, including later address changes. [Enrollment and Revisions](GUIDE.md#enrollment-and-revisions) · [Linux Deployment](DEPLOYMENT.md#seed-based-worker-startup)

The runtime uses the new worker address for subsequent discovery, load, admission, and relay calls. Calls already in progress retain the dialer they started with. Consensus and authority calls continue using the configured replica addresses, so a node that also hosts a replica needs to keep its replica endpoint reachable. Voter promotion uses the existing quorum-approved maintenance operations.

### Containerized Transport Tests

Run the suite on Linux x64 with Python and Docker Compose. For either vcpkg mode, set `VCPKG_ROOT` to the vcpkg checkout. With no mode specified, the runner uses classic mode when `VCPKG_ROOT` is set and native packages otherwise.

```sh
python3 tests/transport/run_compose.py --dependencies native
python3 tests/transport/run_compose.py --dependencies manifest
python3 tests/transport/run_compose.py --dependencies classic
python3 tests/transport/run_compose.py --dependencies classic --nuraft
```

The admission test reserves Alice's slot on a peer and makes the reply arrive after the client's deadline. The origin inspects the same key, first sees `PENDING`, then sees `BOUND` after the destination binds Alice's connection. Replaying Alice's reserve reports `BOUND` again. The destination refuses Bob's booking because its only slot is occupied. The test fixture seeds the local authority with both bookings.

The worker test moves camera bytes across two containers, shares the read between two subscribers, and verifies that a draining worker can still report an earlier booking. The `--nuraft` profile adds three initial voters and a standby in separate containers and verifies source, session, and relay paths through worker and voter replacement. A separate test in the same Compose project enrolls a worker through a seed, changes its address while it is running, and checks admission and camera delivery in coordinator and peer mode. Configure `tests/transport` with `PATCHBAY_BUILD_NURAFT_PROBE=ON` and run CTest to exercise leader replacement, shard quorum loss, snapshot catch-up, and SQLite restart separately.

The probes sometimes segfaulted at exit or aborted with `double free or corruption (fasttop)`. The crash backtraces showed OpenSSL's process-wide cleanup running while gRPC workers were releasing their thread-local OpenSSL state. When the probes can link OpenSSL through gRPC, they call `OPENSSL_init_ssl(OPENSSL_INIT_NO_ATEXIT, nullptr)` before loading TLS credentials to keep OpenSSL from registering its exit handler. [gRPC initialization-order issue](https://github.com/grpc/grpc/pull/43171)

Each run builds the probes and generates fresh credentials in a temporary directory, then removes the test containers and network before returning the result. The default test image is Ubuntu 24.04. Set `PATCHBAY_TEST_IMAGE` to a compatible image with the probes' and OpenSSL's runtime libraries when using a different SDK or dynamically linked system packages. Use `--openssl` to select a particular OpenSSL 3 executable.

## Roadmap

### Peer-to-Peer Operation

Any eligible ingress peer can propose a placement. The Raft group for the home shard commits the decision, and the serving worker pulls a remote stream directly from its owner. Operators can enroll new workers and update their dial addresses through shard zero. A worker can start from pinned seeds and learn the cluster configuration. Voter replacement uses replicas provisioned in the initial configuration. [Dynamic Worker Enrollment](#dynamic-worker-enrollment)

1. **Online Shard Membership.** Plan to let operators add replicas from the enrolled roster and move a shard's replicas across hosts while it serves requests. A new replica will catch up before promotion. Qualify replica changes under worker churn and loss of a seed or voter.
2. **Shard Redistribution.** Once replica changes are reliable, plan to move key ranges between shards. A quorum-approved cutover will give the new shard authority and fence writes through stale routes. Transfer source grants, unresolved attempts, reservations, retry outcomes, and tombstones with the keys. Plan to distribute worker membership records as well, so a change to one worker need only reach the quorum responsible for that record. Source takeover will still require evidence that the prior upstream attempt is inactive.
3. **Peer Connectivity Across Networks.** Qualify dynamic membership on routed Linux networks. For peers behind network address translation or restricted links, consider connection establishment and an authenticated relay fallback in a later stage. Keep direct delivery when peers can reach each other, and preserve authorization for the exact stream and representation on fallback routes.

### Language Bindings

The installed API is C++. The proposed bindings will share a versioned C application binary interface (ABI) over the same engine. The C interface will use opaque handles for the core, sessions, and subscriptions, with explicit close and release operations, status codes, and a documented ownership rule for buffers. It will preserve outcomes such as `OUTCOME_UNKNOWN`, so a wrapper can retry the original request with the same ID and arguments. C++ exceptions and errors from host callbacks will be translated at the language boundary.

| Language | Proposed Binding |
| --- | --- |
| Python | Start with the telemetry example using `ctypes` to call the C library. Expose context managers for handles and return readings through a Python iterator. [Python ctypes documentation](https://docs.python.org/3/library/ctypes.html) |
| Rust | Expose a safe crate backed by C ABI calls, with owned handles that release native resources on `Drop` and typed results for admission and reads. [Rust foreign function interface](https://doc.rust-lang.org/stable/nomicon/ffi.html) |
| Java | Use the Foreign Function and Memory API on Java 22 or later. Wrap native handles in `AutoCloseable` classes and use bounded reads for stream data. [Java foreign function and memory API](https://docs.oracle.com/en/java/javase/22/docs/api/java.base/java/lang/foreign/package-summary.html) |

The first milestone will use the telemetry example to exercise host-reported source observations, admission, and subscriptions in memory. Cluster bindings will follow with host authorization, source callbacks, and relay reads that support cancellation. The callback contract will specify thread use and when a wrapper can release its callback context. Test the bindings by running hosts written in different languages in the same Linux cluster and checking ticket retries, shared relays, and shutdown while a read is in progress.

## Versioning

Patchbay uses `X.Y.Z`. Increment `X` for major refactors or changes to the library's design paradigm, `Y` for substantial feature enhancements within the existing design, and `Z` for hotfixes. Reset the lower components when a higher component advances.

**0.4.0** adds IPv6 and dual-stack networking to the standalone chat example. The origin, worker, and terminal client accept IPv6 literals and DNS names. A worker may advertise a literal IPv6 peer address with a separate TLS certificate name. The Compose runner exercises IPv4-only, IPv6-only, and dual-stack networks. The cluster continues to use peer protocol `2`.

**0.3.0** adds dynamic worker enrollment, startup through pinned seeds, and revisioned dial-address changes in both cluster modes. It uses peer protocol `2`, so upgrade every cluster process together. Reopen voter storage with its existing durable replica identity and shard configuration.

**0.2.1** adds the standalone telemetry example and documents use cases and the roadmap for peer-to-peer operation and language bindings.

**0.2.0** adds concurrent in-memory admission and filters eligible workers before querying peer load. **0.1.0** is the baseline before those performance changes. [Benchmark results](BENCHMARKS.md)

Update the library's CMake version, the standalone examples' package requirements, and the transport-probe manifest together for each release.
