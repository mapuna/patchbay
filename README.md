# Patchbay

Patchbay is an embeddable C++20 library for building distributed applications and moving existing single-process applications across multiple nodes. Its in-memory core coordinates placement and routes while the host supplies its own protocols and application logic. The work of reading sources can be placed independently of the work of serving clients, and a node can do both jobs.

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

### Hosts, Nodes, and Connections

| Term | Meaning |
| --- | --- |
| Host | The application that embeds Patchbay. The host defines source identities, authorizes client subscriptions, and handles its own connections, protocols, and stream transformations. Patchbay coordinates placement and resolves routes. |
| Cluster identifier, `cluster_id` | The opaque value shared by the members of one cluster. Patchbay uses it to verify the scope of peer messages and reservation tickets. |
| Node, `NodeId`, `NodeIncarnation` | A node is a running instance of the host. Its configured `NodeId` stays the same across restarts. Each process start gets a new `NodeIncarnation`, so the cluster can distinguish messages from the previous process. Give distinct nodes distinct `NodeId` values. |
| Logical source, `SourceId` | The input a client subscribes to, such as the video from one camera or the output of one inference request. The host maps every reference to that input to the same `SourceId`, which survives reconnects. Independent inference requests can share an HTTP endpoint and still have different source IDs. |
| Source owner, upstream connection | The source owner is the node assigned to read a source. The upstream connection is the session between that node and the origin that produces the stream, such as the owner's RTSP session with a camera. |
| Serving node, client session, `SessionId` | The serving node runs the host's egress work and delivers its subscriptions. A session can represent a connection, a recording job, or a group of subscriptions that must stay together. A `SessionId` identifies one such unit. |
| `SessionGeneration` | A number that distinguishes successive runs of the same session. The host supplies a new generation when it starts a replacement connection or job, so that a delayed close applies to the earlier run. |
| Session reservation, bind | The destination sets aside a slot for one host session. Binding consumes that reservation once. The destination uses its own elapsed-time clock to decide when the slot expires. |
| Public client admission, `ClientSessionAdmission` | The installed contract for requesting or cancelling a ticket, reconciling a request by ID, and preparing a binding at the destination. The host authorizes and starts its own egress work. |
| Client bind handle, `ClientSessionBinding` | The handle for one authorized host session. Close or destruction releases its bound slot. The host retains control of the connection or job. |
| Active session table | The destination's record of accepted connections. It keeps the session ID and generation together so a disconnect applies to the right connection. |
| Session load | The number of active connections plus the slots still reserved for incoming connections. The serving node uses this count to work out whether it can accept another client. |
| Session destination | The node proposed for an incoming client. Patchbay chooses among nodes that are eligible and have room according to their reported counts. The destination checks its current count when it reserves the slot. |
| Booking proposal, `propose_session_booking()` | Selects an eligible node and its verified process incarnation, allocates a reservation ID for a new attempt, and asks the local authority to commit the booking. |
| Destination admission, `SessionAdmission` | The destination checks that the booking names its node and process, then counts active connections and unexpired reservations under one lock. The authority submits a committed booking with a reservation ID. A retry uses the same ID and the same session and destination details. |
| Cluster runtime, `ClusterCore` | The host's networked entry point for worker membership, source state, session admission, and peer relays. Coordinator mode uses one authority group. Peer mode uses fixed home shards. |
| Source directory cursor | A set of positions, one per authority shard. A consumer uses it to recover changed sources and removals after an earlier read. |
| Authority snapshot | A durable copy of committed placement state and retry history through a particular Raft index. A voter can install it before continuing with newer log entries. |
| Booking inspection, `SessionAdmission::inspect()` | Looks up the original reservation key at the destination and reports its retained decision as of the destination's clock. An empty result means this process has no record of the booking. |
| Peer control RPCs, `PeerControl` | `Hello` identifies a process. Other calls report load, reserve, inspect or cancel a slot, open a relay, or carry a command or replication message for a session shard. `NO_RECORD` after a lost reserve reply leaves Alice's original booking unresolved. |
| Worker membership, `PeerMembership` | Combines configured endpoints with revisioned process records. An active worker can take new work. A draining worker keeps earlier bookings. A retired process cannot return under an old incarnation. |
| Voter membership | The fixed voter list identifies the Raft replicas for each shard. The current voter incarnation is tracked independently of the worker state, so a node can stop taking sessions and keep voting. |
| Home shard, `PeerShardMap` | A fixed voter group responsible for one key. The map hashes source IDs, session IDs, and admission request IDs in distinct namespaces. The session shard records the booking and the request shard remembers the arguments and issued ticket. |
| Wire reservation key | Carries the session ID and generation, destination node and incarnation, and reservation ID. Generation zero is valid and must be sent explicitly. |
| Peer trust, `PeerTrust` | The peer certificate must contain one DNS name that matches the name configured for its node ID. A peer control message must match the cluster, mode, and protocol version. A booking call must also come from the current process incarnation. |
| Peer TLS credentials, `PeerTlsCredentials` | The application's certificate chain, private key, and trusted roots configure both ends of a peer connection. The listener requires a verified client certificate. The dialer verifies the server certificate and endpoint name. Both require TLS 1.3 or later. |
| Peer control service, `PeerControlService` | Verifies the caller and the exact destination, then checks whether the caller may reserve or inspect that booking. An accepted reserve uses the same admission table that binds the host session. |
| Peer control listener and client, `PeerControlListener` and `PeerControlClient` | The listener serves peer RPCs over mutual TLS. The client verifies the responder against the configured peer and checks the destination incarnation and full reservation key before passing a booking reply to the authority. A timeout or invalid reply leaves the committed booking available for recovery. |
| Booking record, `SessionBookingRecord` | The authority's current reservation key, revision, and recorded destination result. The revision lets the authority detect an update based on an older view of the booking. |
| Local booking authority, `LocalSessionBookingAuthority` | Keeps one current booking per session generation in memory and serializes proposals and destination replies. The caller supplies authorized proposals and verified peer identities. |
| Booking recovery, `recover_session_booking()` | Reads the committed record, inspects the original destination, and submits the verified observation against the revision it read. The host supplies the authority and transport operations. |
| Reserve dispatch, `dispatch_session_booking()` | Sends the original committed key to its authenticated destination and records the matching reply. A lost reserve reply leaves that key available for inspection or redelivery. |
| Local session admission, `admit_local_session()` | Runs the proposal and reserve steps for one connection. It gives ingress a route after a committed `PENDING` reply, or returns the booking that needs reconciliation. |
| Client ingress | The host code that accepts, redirects, or proxies an incoming client connection. A session ingress route carries the exact reservation the host presents to the destination when binding the connection. The destination checks that the reservation can still bind. |
| Ingress endpoint, `SessionIngressEndpoint` | The node and process incarnation verified by the host, together with the host operation that delivers this client's connection and presents its reservation for bind. |
| Ingress receiver, `SessionIngressReceiver` | The destination's record for one authenticated socket. It checks the socket's session and generation against the authorized booking, acknowledges a successful bind on that socket, and releases the slot when the host closes it. |
| `Subscription`, `RepresentationKey` | A subscription records which connection wants which source and in which form. The representation key identifies the form and its sharing rules. For example, blurred and unblurred versions of the video from one camera need different keys. The host authorizes the subscription before delivering it or sharing a relay. |
| Peer relay | Forwarding the current stream from its owner to the node serving the client. The names `PeerFeedKey` and `PeerFeedInterest` use *feed* for the stream carried over that relay. |
| Relay key, `PeerFeedKey` | Identifies the exact stream instance, representation, and receiving process so Patchbay can tell which subscribers can share the relay. A camera reconnect or a restart of the receiving process changes the key. |
| Relay demand, `PeerFeedInterest` | Whether the serving process still needs the relay. Each complete subscriber list has a revision number. A higher number means a newer list for that relay. |
| Relay reader and pool, `PeerRelayReader` and `PeerRelayPool` | The owner reads chunks from its existing stream. The receiving pool starts one remote read per relay key and gives each local subscriber a bounded queue. |
| Peer identity and relay access | The source owner checks which node and process asked for the relay, then checks whether that process has permission to receive the requested representation of the current stream. A node allowed to receive blurred video needs separate permission for unblurred video. |
| Relay state and action | The state describes what the transport knows about the relay, such as whether it is open or still opening. The action tells the transport what to do next. The transport is the code that moves the stream between nodes. |
| Source route | Where a serving node gets the current stream. A local route means this process owns the stream. A remote route means the serving node gets the stream from another node. An unavailable route means there is currently no stream this process can use. |

### Client Admission Examples

Alice's host supplies a request ID and her session identity, including the connection generation. A successful reserve returns a `SessionAdmissionTicket` naming the destination process and the reservation to present there. If a reply is lost, the host repeats the same admission request. The public contract distinguishes a ticket that can be presented for bind from a report that the connection already bound. At the destination the host gives each authenticated socket its own binding handle, so a retry on Alice's socket can recover its acknowledgement.

Suppose node B has room for 10 client sessions and 9 are active. Alice and Bob ask to connect at about the same time, and both bookings reach B. If B handles Alice's request first, it has 9 active sessions and 1 pending reservation when it checks Bob's request, so it returns `FULL`. A node C with 11 sessions and room for 12 is still a candidate for Bob. The coordination backend will record a new booking for C before asking C to reserve the slot. When B binds Alice's connection, it has 10 active sessions and 0 pending reservations.

If B's reply to Alice is lost, repeating her booking returns the current state of her original reservation. While it is pending, the retry keeps the original deadline. If Alice binds in time, B reports `BOUND` even after she disconnects. If her reservation expires before she binds, B reports `EXPIRED` and can use the slot for a fresh booking. A repeated refusal for Bob's old ID still returns `FULL` even if a slot has since opened. B retains these decisions for the life of the process so delayed retries cannot create a new reservation.

If B leaves after Alice's reservation expires and rejoins with a new process incarnation, a fresh request can select the new process. Alice must present the new ticket because the original ticket names the retired process.

If an SFU changes its mind about an FFmpeg recording job before binding, it cancels the unused ticket to free the slot. If binding has already won, cancellation reports `ALREADY_BOUND`. The SFU stops its own job and closes the binding when that session ends. Camera URLs and credentials stay with the SFU.

`resolve_session_ingress()` uses the authority's current booking and the recorded reply from the authenticated destination. After B's matching `PENDING` reply is recorded, it gives ingress Alice's exact reservation key. A recorded `BOUND` result tells ingress that the bind already happened. If the reply is missing, refers to another booking, or reports that it reached the wrong process, ingress must reconcile the original booking. A matching `FULL`, `CANCELLED`, or `EXPIRED` reply lets the helper propose another eligible node, such as C for Bob. The authority must commit a fresh booking and record that node's reply before ingress can use the new route.

`dispatch_session_ingress()` checks that the route names Alice's connection generation and the endpoint the host verified for B. It then hands the reservation to the host operation for that connection. If B binds Alice's socket and the reply is lost, the result is `RECONCILE`. Ingress checks the same reservation at the same process. B can report the earlier bind, and a second socket presenting the same reservation is refused by the destination.

If Alice disconnects before that check, B's `inspect()` still reports `BOUND` for the original key. If B has no record of a booking ID, inspection returns an empty result. The authority still has to reconcile the request because the original booking could be in flight. For a pending reservation, B checks expiry against the original deadline.

When B's authenticated inspection reply reports `BOUND`, `record_session_booking_reply()` can advance Alice's booking from `PENDING` to `BOUND`. The destination process, reservation key, and expected revision must match the current record. A reply based on an older revision requires a fresh read. If an older `PENDING` reply arrives after `BOUND` is recorded, the recorded outcome stays `BOUND`. The coordination backend will apply this rule as a serialized command before making the result available to ingress.

If the authority commits Alice's `BOUND` update but the command reply is lost, `recover_session_booking()` reads the authority again. An unchanged `PENDING` record leaves the submission unresolved. A read that confirms `BOUND` lets ingress recover that outcome. If the read returns a replacement booking, the helper ends recovery of the original key. The host supplies the callbacks for reading committed state, inspecting B over an authenticated connection, and submitting the conditional command.

The local authority records Bob's first booking before B is asked to reserve the slot. If two proposals for Bob's connection arrive together, only one key becomes current. If B later reports `FULL`, a proposal for C can replace B's booking by naming its current revision and a fresh reservation ID. The authority keeps used IDs so a delayed command cannot make B's old booking current again. The local implementation keeps its records in memory for the life of the authority.

`propose_session_booking()` connects the count policy to that authority. If B reports `FULL` for Bob, the helper can choose C, copy C's verified incarnation into a fresh key, and commit it against the revision that recorded B's refusal. A competing proposal can win that commit instead. The helper reads the authority again and returns the winning record, which reserve dispatch checks before sending it. While B's result remains unresolved, the helper returns B's original key and skips ID allocation.

If B reserves a slot for Bob but its reserve reply is lost, `dispatch_session_booking()` reports `DELIVERY_UNKNOWN`, and there is still no recorded reply for ingress to use. The host can inspect B or send the same key again. B reports the existing reservation under its original deadline. Once the authority records B's `PENDING` reply, ingress can use that key to route Bob's connection.

`admit_local_session()` runs those steps in one call. If B replies `FULL`, the call removes B from its candidate list and can try C. If C acknowledges Bob's reservation and the authority records it, the call returns C's route. If C's reply is lost, the call returns C's exact key for recovery. The host supplies endpoint lookup and ID allocation, and uses the returned route to steer the connection.

At B, the host gives each authenticated socket its own `SessionIngressReceiver` before it starts serving the session. The receiver compares the reservation presented on that socket with the authority's current booking before consuming the slot. A retry on Alice's original, still-open socket can recover the acknowledgement. A second socket cannot recover it, and closing that second socket leaves Alice's active slot in place. Closing or destroying the receiver for the original socket releases its slot.

If B accepts Alice's reconnect as generation 2 before it receives the disconnect for generation 1, the active session table temporarily counts both connections. When the old disconnect arrives, B removes generation 1. Generation 2 stays active and still counts toward B's load.

### Shared Relay Lifetime

Suppose node A reads `camera-7` and its current stream instance is `stream-12`. Alice and Bob each have a session on node B and are subscribed to the same shareable representation of `camera-7`. B can receive one copy of `stream-12` from A and deliver it to both sessions. That forwarding from A to B is the peer relay.

If Alice leaves, B still needs the relay for Bob. When Bob leaves too, B can release it. `PeerFeedInterest` tracks those changes and remembers the newest revision so an older subscriber list cannot restart forwarding. Node A may still need its camera connection to serve another node.

If Bob leaves while the relay is still opening, B checks whether the open succeeded. If it did, B asks the transport to close the relay. If the relay is already closed, B has nothing else to do.

### Assignments, Grants, and Attempts

A `SourceAssignment` records the intended owner of a source, including its node ID and process incarnation. The coordination backend orders ownership changes for that source using `OwnershipGeneration`. For a given source, a later generation supersedes the earlier one.

The **coordination authority** is the part of Patchbay that commits decisions for the source. It issues a **grant** that permits the current owner, in its current process incarnation, to open the source under a particular ownership generation. There is at most one current grant per source. An **authorized attempt** is a specific upstream open that the authority has recorded under that grant. The host supplies any credentials that the origin requires.

An `UpstreamAttempt` pairs the original assignment with an `UpstreamAttemptId`. Retrying or inspecting an open refers to that same attempt ID. A fresh open requires a new authorized attempt. A `StreamInstance` identifies the stream produced by a successful open and records the assignment in effect at the time. Use a fresh `StreamInstanceId` for every successful open, including reconnects by the same owner under the same generation.

### Source Acquisition Adapter

The host implements `SourceAcquisitionAdapter` using its source protocol client. `acquire()` carries out an authorized open, `retire()` requests closure of the session for the specified attempt, and `inspect_attempt()` asks the adapter to establish the state of that attempt. A delayed retirement still refers to the original attempt, even if a newer stream is already serving clients.

To **dispatch** an attempt is to hand it to the host adapter to carry out. `dispatch_acquire()` checks that the requested open is still authorized for this node and this running process. If the check passes, it calls the local adapter's `acquire()` method.

Each operation returns an `UpstreamObservation` for the attempt with one `UpstreamOutcome` value.

| Outcome | Meaning |
| --- | --- |
| `UpstreamInProgress` | The operation is underway. The caller can inspect the attempt later. |
| `UpstreamReady` | The adapter reports an open session and its stream instance ID. |
| `UpstreamInactive` | The adapter has evidence that the session ended or that the attempt failed before opening one. |
| `UpstreamOutcomeUnknown` | The adapter cannot establish what happened. Keep the original attempt ID for inspection. Retry that same ID only if the adapter can recognize it and avoid a second open. |

An empty result from `dispatch_acquire()` means Patchbay rejected the request before calling the adapter. If the adapter throws or returns an unusable reply, Patchbay returns `UpstreamOutcomeUnknown` for the original attempt. The source may already have accepted the open by then.

`ready_stream()` extracts the stream instance from a ready observation. Before publishing it, the authority checks that the observation matches the current authorized attempt.

### Camera Reconnect

Suppose node A reads `camera-7` under ownership generation 4. Its authorized attempt `open-12` succeeds and produces `stream-12`. If the connection fails and the same owner is authorized to reconnect under generation 4, the next open gets a new attempt ID and, on success, a new stream instance ID. The `SourceId`, `NodeId`, `NodeIncarnation`, and `OwnershipGeneration` stay the same in this example. The serving node uses the new stream instance ID to distinguish fresh data from a delayed packet from `stream-12`.

## Source Ownership and Recovery

Keeping one active upstream session per logical source is a best-effort goal. During a planned handoff, the adapter will retire the former owner's session before the replacement opens. After a failure, an isolated owner may still be connected to the source. If the adapter cannot confirm that the previous session has ended, recovery may open a replacement while the previous session is still active. Data produced during the interruption may be lost.

## Coordination and Placement

The first iteration balances assigned source counts and session load independently. In `coordinator` mode, one logical coordinator orders placement changes. In `peer` mode, peers propose placements and each source or session record has a replicated authority in its assigned shard. Both modes require TLS 1.3 or later on every connection between nodes, including consensus and stream relays. A later policy will account for bandwidth and compute, including the traffic added or removed when a move changes which nodes receive a relay.

The existing streaming core will use the library through its own adapters. The standalone text chat example embeds the installed public interface in both modes. Each user's outgoing messages and receiving subscriptions can be placed on different workers. [Text chat example](examples/chat/README.md)

The transport probes and chat example each have a Docker Compose suite. The chat example also includes a two-host VPN setup.

## Source Tree

`include/patchbay/` holds the public headers. `src/` holds the implementation used inside the library.

| File | Data or Operation |
| --- | --- |
| [include/patchbay/client_admission.hpp](include/patchbay/client_admission.hpp) | Defines the portable request, ticket, and outcomes for public client admission, plus the service and per-connection bind and close interfaces. |
| [include/patchbay/core.hpp](include/patchbay/core.hpp) | Exposes the in-memory core, its node and source lifecycle, and its subscription, route, and relay decisions. |
| [include/patchbay/identifiers.hpp](include/patchbay/identifiers.hpp) | `SourceId`, `NodeId`, and `SessionId` distinguish the logical source, the stable node, and the client session. |
| [include/patchbay/source_assignment.hpp](include/patchbay/source_assignment.hpp) | `SourceAssignment` records the intended owner, its process incarnation, and the source ownership generation. |
| [include/patchbay/upstream_attempt.hpp](include/patchbay/upstream_attempt.hpp) | `UpstreamAttempt` keeps the attempt ID and original assignment together so replies and retries can refer to the same open. |
| [include/patchbay/stream_instance.hpp](include/patchbay/stream_instance.hpp) | `StreamInstance` identifies a successful upstream open, including a reconnect under the same assignment. |
| [include/patchbay/upstream_observation.hpp](include/patchbay/upstream_observation.hpp) | `UpstreamObservation` records the adapter's result for an attempt. `ready_stream()` returns a stream instance when the adapter reports it ready. |
| [include/patchbay/source_acquisition.hpp](include/patchbay/source_acquisition.hpp) | `SourceAcquisitionAdapter` is the interface the host implements to open, retire, and inspect an upstream attempt through its source protocol client. |
| [include/patchbay/subscription.hpp](include/patchbay/subscription.hpp) | `Subscription` identifies a client connection by session ID and generation and pairs it with a source and representation key. |
| [src/active_sessions.hpp](src/active_sessions.hpp) | `ActiveSessions` binds a reservation at its destination, counts the accepted connection, and releases its entry when that connection closes. |
| [src/count_placement.hpp](src/count_placement.hpp) | `choose_least_loaded_node()` selects the eligible node with the lowest count, breaking ties by whether a node can reuse a stream it already receives and then by node ID. |
| [src/core.cpp](src/core.cpp) | Tracks exact node incarnations, applies subscription revisions, and resolves local and remote routes and relay demand. |
| [src/core_client_admission.cpp](src/core_client_admission.cpp) | Connects the installed client API to the local booking and ingress protocol. Reconciles request retries and releases the exact socket's subscriptions on close. |
| [src/core_sources.cpp](src/core_sources.cpp) | Registers and places sources, advances the source directory, and coordinates upstream authorization, dispatch, retirement, and handoff. |
| [src/core_state.hpp](src/core_state.hpp) | Holds the shared records and synchronizes the updates used by the in-memory core. |
| [src/local_session_admission.hpp](src/local_session_admission.hpp) | `admit_local_session()` proposes and delivers bookings, advances past definitive refusals, and returns a route or the key to reconcile. |
| [src/peer_feed_interest.hpp](src/peer_feed_interest.hpp) | `PeerFeedInterest` uses numbered subscriber lists to report when the serving process starts or stops needing a relay. |
| [src/peer_feed_key.hpp](src/peer_feed_key.hpp) | `make_peer_feed_key()` identifies a reusable relay for an authorized subscription and its remote route. |
| [src/peer_shard_map.hpp](src/peer_shard_map.hpp) | Maps source, session, and admission request IDs to fixed voter groups. |
| [src/peer_relay_access.hpp](src/peer_relay_access.hpp) | `may_open_peer_relay()` checks that a relay request matches the verified peer, current stream, and authorized representation. |
| [src/peer_relay_action.hpp](src/peer_relay_action.hpp) | `choose_peer_relay_action()` uses subscriber demand and the observed relay state to decide whether to open, close, inspect, or leave the relay alone. |
| [src/session_admission.hpp](src/session_admission.hpp) | `SessionAdmission` books slots against current load, inspects retained decisions by reservation key, and serializes binds, cancellations, and disconnects with the capacity check. |
| [src/session_booking_authority.hpp](src/session_booking_authority.hpp) | `LocalSessionBookingAuthority` commits and reads one current booking per session generation, applies verified replies, and requires a safe outcome and fresh ID before replacement. |
| [src/session_booking_proposal.hpp](src/session_booking_proposal.hpp) | `propose_session_booking()` turns the count policy's choice into a committed key with a verified incarnation and returns the current record if another proposal wins. |
| [src/session_booking_record.hpp](src/session_booking_record.hpp) | `record_session_booking_reply()` checks the booking revision and verified destination before recording a reply and preserves terminal outcomes against delayed observations. |
| [src/session_booking_recovery.hpp](src/session_booking_recovery.hpp) | `dispatch_session_booking()` delivers the committed reservation request, and `recover_session_booking()` inspects it. Both record a matching reply through the authority before returning a result to ingress. |
| [src/session_ingress.hpp](src/session_ingress.hpp) | `resolve_session_ingress()` uses a recorded destination reply to produce a route, report a prior bind, request reconciliation, or propose another eligible node after a definitive refusal or release. |
| [src/session_ingress_dispatch.hpp](src/session_ingress_dispatch.hpp) | `dispatch_session_ingress()` checks the connection and authenticated destination before handing the exact reservation to the host. It requests reconciliation if the bind reply is missing or fails to match. |
| [src/session_ingress_receiver.hpp](src/session_ingress_receiver.hpp) | `SessionIngressReceiver` binds the current authorized reservation to one authenticated connection and serializes its bind and disconnect. |
| [src/session_load.hpp](src/session_load.hpp) | `measure_session_load()` counts active connections and pending reservations at a destination. `SessionLoad` checks whether another slot fits under the node's limit. |
| [src/session_placement.hpp](src/session_placement.hpp) | `choose_session_destination()` skips full nodes and uses the count policy to propose a destination for a client. |
| [src/session_reservation.hpp](src/session_reservation.hpp) | `SessionReservation` tracks a slot at the destination and accepts a matching bind or cancellation while it is pending and unexpired. |
| [src/session_ticket.hpp](src/session_ticket.hpp) | Converts between the host ticket and the reservation key shared by both admission implementations. |
| [src/source_acquisition_dispatch.hpp](src/source_acquisition_dispatch.hpp) | `dispatch_acquire()` calls the adapter when the requested attempt matches the current authorization and belongs to the local process. It reports an unknown outcome if the adapter throws or returns an observation for a different attempt. |
| [src/source_readiness.hpp](src/source_readiness.hpp) | `resolve_ready_stream()` returns a stream instance only when a ready observation matches the currently authorized attempt. |
| [src/source_route.hpp](src/source_route.hpp) | `resolve_source_route()` tells a serving process whether a ready stream is local, remote, or unavailable. A route identifies the stream and the owning process. |
| [cmake/patchbay-grpc.cmake](cmake/patchbay-grpc.cmake) | Discovers gRPC, Protobuf, and their code generators, and generates bindings under the build directory. |
| [include/patchbay/cluster.hpp](include/patchbay/cluster.hpp), [src/transport/cluster.cpp](src/transport/cluster.cpp) | Give a host the same source, session, and relay operations in coordinator and peer mode. The runtime applies worker membership, checks bound subscriptions, and passes current attempts to the host adapter. |
| [src/source_authority_state.hpp](src/source_authority_state.hpp), [src/transport/peer_source_commands.hpp](src/transport/peer_source_commands.hpp), [src/transport/source_authority_wire.hpp](src/transport/source_authority_wire.hpp) | Apply source changes on their home shard, retain exact retry results, and serve paged directory changes, including removed sources. |
| [src/transport/cluster_source_placement.hpp](src/transport/cluster_source_placement.hpp) | Proposes a bounded batch of source moves using eligibility, owner incarnations, and prospective assignment counts. |
| [src/transport/CMakeLists.txt](src/transport/CMakeLists.txt), [cmake/patchbay-core.cmake](cmake/patchbay-core.cmake), [cmake/patchbay-cluster-dependencies.cmake.in](cmake/patchbay-cluster-dependencies.cmake.in) | Build one core implementation for the library and probes and export the optional cluster archive with its dependencies. |
| [src/transport/peer_control.proto](src/transport/peer_control.proto) | Defines discovery, load, booking, relay, Raft, worker directory, source, and checkpoint messages. |
| [src/transport/peer_control_node.hpp](src/transport/peer_control_node.hpp), [src/transport/peer_control_node.cpp](src/transport/peer_control_node.cpp) | Own the control listener, dialers, worker and voter rosters, and shared local admission table. |
| [src/transport/peer_control_service.hpp](src/transport/peer_control_service.hpp), [src/transport/peer_control_service.cpp](src/transport/peer_control_service.cpp) | Check exact processes and dispatch peer operations to the local admission table, relay reader, or shard. |
| [src/transport/peer_control_transport.hpp](src/transport/peer_control_transport.hpp), [src/transport/peer_control_transport.cpp](src/transport/peer_control_transport.cpp) | Open a peer listener and send control, relay, and Raft calls. Match replies to the expected process and operation. |
| [src/transport/peer_membership.hpp](src/transport/peer_membership.hpp) | Applies worker or voter incarnation records and preserves retired incarnations. |
| [src/transport/worker_directory.hpp](src/transport/worker_directory.hpp) | Commits joins, drains, and departures in order, including retirement after confirmed process exit. Peers apply the records from their last observed cursor. |
| [src/transport/peer_relay_io.hpp](src/transport/peer_relay_io.hpp), [src/transport/peer_relay_wire.hpp](src/transport/peer_relay_wire.hpp) | Define the host reader and encode the relay's exact stream and process identities. |
| [src/transport/peer_relay_pool.hpp](src/transport/peer_relay_pool.hpp), [src/transport/peer_relay_pool.cpp](src/transport/peer_relay_pool.cpp) | Share a receiving relay and bound the queue for each local subscriber. |
| [src/transport/peer_booking_commands.hpp](src/transport/peer_booking_commands.hpp), [src/transport/nuraft_booking_machine.hpp](src/transport/nuraft_booking_machine.hpp) | Apply committed commands deterministically and serialize the applied authority state for Raft snapshots. Authority reads pass through the Raft log and require a quorum. |
| [src/transport/peer_raft_node.hpp](src/transport/peer_raft_node.hpp), [src/transport/peer_raft_node.cpp](src/transport/peer_raft_node.cpp) | Run local replicas, route each key to its home shard, and apply voter maintenance on the quorum-confirmed shard leader. |
| [src/transport/raft_entry_wire.hpp](src/transport/raft_entry_wire.hpp), [src/transport/raft_sqlite_storage.hpp](src/transport/raft_sqlite_storage.hpp), [src/transport/raft_sqlite_storage.cpp](src/transport/raft_sqlite_storage.cpp) | Preserve entry type, term, and payload across transmission. Store the vote, configuration, checkpoint, and log in SQLite. |
| [src/transport/peer_session_admission.hpp](src/transport/peer_session_admission.hpp), [src/transport/peer_session_admission.cpp](src/transport/peer_session_admission.cpp) | Implement `ClientSessionAdmission` using the replicated booking and local binding table. |
| [src/transport/peer_identity.hpp](src/transport/peer_identity.hpp) | Checks peer control identities against the TLS connection and configured membership, including the current incarnation for booking calls. |
| [src/transport/peer_tls.hpp](src/transport/peer_tls.hpp) | Builds listener and dialer credentials with mutual certificate verification and a TLS 1.3 minimum. |
| [src/transport/session_booking_wire.hpp](src/transport/session_booking_wire.hpp) | Converts complete reservation keys and known destination decisions between the admission table and the peer control messages. |
| [tests/admission.cpp](tests/admission.cpp) | Exercises delayed source observations, removal during acquisition, cluster-scoped tickets, and concurrent cancel and bind through the public API. |
| [tests/transport/CMakeLists.txt](tests/transport/CMakeLists.txt) | Builds the standalone TLS and peer admission probes. |
| [tests/transport/admission_probe.cpp](tests/transport/admission_probe.cpp) | Uses the production listener, client, service, and destination admission table to exercise authenticated booking recovery across processes. |
| [tests/transport/peer_node_probe.cpp](tests/transport/peer_node_probe.cpp) | Exercises discovery, accepted membership, load, cancellation, shared payload delivery and a stale destination across two workers. |
| [tests/transport/nuraft_probe.cpp](tests/transport/nuraft_probe.cpp) | Tests election, shard isolation, snapshot installation on a lagging voter, and SQLite restart using in-process links. |
| [tests/transport/peer_raft_probe.cpp](tests/transport/peer_raft_probe.cpp) | Exercises booking recovery, public worker membership, a source grant, and a camera relay across separate containers in both startup modes. |
| [tests/transport/compose.yaml](tests/transport/compose.yaml) | Runs TLS and admission checks across separate containers using one Compose project. |
| [tests/transport/generate_certificates.py](tests/transport/generate_certificates.py) | Creates disposable test CAs and separate client and server credentials for the TLS acceptance and rejection cases. |
| [tests/transport/probe.cpp](tests/transport/probe.cpp) | Runs either end of the gRPC qualification probe. The listener verifies the client certificate, and the service checks its DNS identity. |
| [tests/transport/probe.proto](tests/transport/probe.proto) | Defines the TLS qualification RPC. The server reads the client identity from the authenticated connection and returns the accepted DNS name. |
| [tests/transport/run_compose.py](tests/transport/run_compose.py) | Builds the probes, issues test credentials, runs the Compose suite, and removes the project after each run. |
| [tests/transport/test_tls_material.hpp](tests/transport/test_tls_material.hpp) | Initializes OpenSSL when linked through gRPC and reads the disposable PEM files used by the probes. |
| [tests/transport/vcpkg.json](tests/transport/vcpkg.json) | Declares the probe dependencies for a build that uses vcpkg manifest mode. |
| [examples/chat](examples/chat/README.md) | Builds the standalone text chat against the installed cluster package and exercises placement, subscription delivery, and recovery in both modes. |

## Build and Installation

Follow the platform setup and install commands for Linux, Windows, or macOS. [Build Dependencies](DEPENDENCIES.md)

Set `CMAKE_PREFIX_PATH` to the resulting install directory when configuring the host. The CMake target `patchbay::patchbay` links the static library, supplies the public include directory, and requires C++20 for code that uses it.

```cmake
find_package(patchbay CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE patchbay::patchbay)
```

Set `PATCHBAY_BUILD_TESTS=ON` when configuring Patchbay to enable the admission regression suite. Build the project and use `ctest --test-dir build --output-on-failure` to run it from the source directory.

### Networked Runtime

Set `PATCHBAY_BUILD_TRANSPORT=ON` to compile the private `patchbay_peer_transport` target with the main build. The standalone probes build that same target. Both entry points support compatible OS packages, a project vcpkg manifest, or preinstalled packages in a centralized vcpkg checkout. [Transport build dependencies](DEPENDENCIES.md#transport-dependencies)

```sh
cmake -S tests/transport -B build/probe-native
cmake --build build/probe-native --config Release
```

Set `PATCHBAY_BUILD_PEER_RAFT=ON` to build and install the networked library. Hosts can use it through `<patchbay/cluster.hpp>` and select either startup mode through `ClusterOptions::local.mode`. The default build provides `patchbay::patchbay` and the in-memory API.

Patchbay 0.1.0 targets Linux. Windows and macOS are deferred to a later release.

```cmake
find_package(patchbay 0.1.0 EXACT CONFIG REQUIRED COMPONENTS cluster)
target_link_libraries(my_app PRIVATE patchbay::cluster)
```

Give every process the same cluster ID, endpoints and TLS names, ordered shard map, and replica IDs and incarnations. In coordinator mode use one shard. In peer mode each source and session has a fixed home shard. A worker can also host a voter. Provision each voter's persistent directory with `ClusterStorage::CREATE` once and use `ClusterStorage::REOPEN` when opening the same replica data again. Keep the endpoint's voter incarnation with the durable replica and give each worker process a fresh `NodeRegistration::incarnation`. A host without a replica needs no replica directory. Call `join_node()` when the worker starts and retry until quorum accepts it. `drain_node()` closes new local admissions. `leave_node()` waits for the host to move or remove sources and finish all local sessions and reservations.

If A accepts Carol, the session authority records a reservation for B. B checks its own active and pending counts and replies before A gets a ticket. The host redirects or proxies Carol to B, where a binding consumes the same reservation that B counted. Retry the original admission request to recover the reservation or its recorded bind.

For a camera, register its nonsecret catalog reference, choose an eligible owner by assigned source count, then submit that exact owner and the source revision. Keep the owner and the request ID when retrying. The owner commits a dispatch revision before calling its `SourceAcquisitionAdapter`. Record the returned observation with that revision. If the host gets an indeterminate result, keep the original attempt and reconcile it with the adapter. A planned handoff withdraws the route and waits for evidence that the old attempt is inactive before replacing the assignment. After a join or drain, `plan_source_placements()` proposes a bounded batch. The host supplies eligibility and applies each proposal against its source revision after any required retirement.

After B binds Alice and Bob, B supplies each session's authorized targets through `set_subscriptions()`. The owner supplies a `ClusterRelayReader` for the exact camera stream and representation. B shares one remote read between the subscriptions, and `read_peer_demand()` reports two subscribers to that stream and representation. Closing Alice's handle leaves Bob's active. A subscriber that fills its queue sees `OVERRUN`. After a terminal relay result, resolve the current route again before opening a replacement handle. A relay chunk may contain up to 64 KiB.

`read_source_directory()` returns current source records and a cursor per shard. Pass that cursor back to collect changed records, including tombstones. Each shard is read independently. A retryable source mutation may return `OUTCOME_UNKNOWN` if the runtime cannot confirm the decision. Reissue the same request ID, revision, and arguments to recover the result. The host owns callbacks and closes admission, binding, and relay handles before destroying the runtime.

### Recovering a Failed Worker

Once the host has confirmed that the old process stopped, call `retire_failed_worker()` on the shard-zero leader with its stable node ID, exact old worker incarnation, and a nonsecret reference to the evidence. A replacement process can then join with a fresh worker incarnation. The authority remembers retired incarnations across restart. If Alice's serving process crashed, reconnect her under a new session generation. If the failed worker owned a camera, reconcile its original attempt through the host adapter and record confirmed inactivity before moving its assignment. Process exit alone leaves the state at the origin unknown.

### Replacing a Voter

List spare replica identities in the initial shard map with `ClusterVoter::standby = true`. Start the selected spare with its own persistent data before running `add_voter()` on the shard leader. NuRaft catches it up as a nonvoting member, then commits its promotion. Use `read_local_authority()` on the quorum-confirmed leader to observe the committed configuration. Retry `BUSY` while a change is in progress. After the spare is voting, call `remove_voter()` for the old member. If the old member is the leader, call `transfer_leadership()` first and wait for the successor to report the current authority. Serialize maintenance for a shard. Each standby identity is provisioned once and remains bound to its own durable history. An exhausted standby list requires a new deployment plan.

The host decides when to run the count planner and carries out its proposed handoffs. Bandwidth- and compute-aware placement belongs to the next iteration.

### Containerized Transport Tests

Run the suite on Linux x64 with Python and Docker Compose. For either vcpkg mode, set `VCPKG_ROOT` to the vcpkg checkout. With no mode specified, the runner uses classic mode when `VCPKG_ROOT` is set and native packages otherwise.

```sh
python3 tests/transport/run_compose.py --dependencies native
python3 tests/transport/run_compose.py --dependencies manifest
python3 tests/transport/run_compose.py --dependencies classic
python3 tests/transport/run_compose.py --dependencies classic --nuraft
```

The admission test reserves Alice's slot on a peer and makes the reply arrive after the client's deadline. The origin inspects the same key, first sees `PENDING`, then sees `BOUND` after the destination binds Alice's connection. Replaying Alice's reserve reports `BOUND` again. The destination refuses Bob's booking because its only slot is occupied. The test fixture seeds the local authority with both bookings.

The worker test moves camera bytes across two containers, shares the read between two subscribers, and verifies that a draining worker can still report an earlier booking. The `--nuraft` profile adds three initial voters and a standby in separate containers. It drives source, session, and relay paths, then replaces a crashed worker and a voter in coordinator and peer mode. Configure `tests/transport` with `PATCHBAY_BUILD_NURAFT_PROBE=ON` and run CTest to exercise leader replacement, shard quorum loss, snapshot catch-up, and SQLite restart separately.

The probes sometimes segfaulted at exit or aborted with `double free or corruption (fasttop)`. The crash backtraces showed OpenSSL's process-wide cleanup running while gRPC workers were releasing their thread-local OpenSSL state. When the probes can link OpenSSL through gRPC, they call `OPENSSL_init_ssl(OPENSSL_INIT_NO_ATEXIT, nullptr)` before loading TLS credentials to keep OpenSSL from registering its exit handler. [gRPC initialization-order issue](https://github.com/grpc/grpc/pull/43171)

Each run builds the probes and generates fresh credentials in a temporary directory, then removes the test containers and network before returning the result. The default test image is Ubuntu 24.04. Set `PATCHBAY_TEST_IMAGE` to a compatible image with the probes' and OpenSSL's runtime libraries when using a different SDK or dynamically linked system packages. Use `--openssl` to select a particular OpenSSL 3 executable.
