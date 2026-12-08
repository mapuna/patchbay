# Patchbay API and Source Reference

The camera guide follows the operations in the order the host encounters them. Use the type names and source links here to find the implementation behind each step. [How Patchbay Works](GUIDE.md)

## API Terminology

### Hosts, Nodes, and Connections

| Term | Meaning |
| --- | --- |
| Host | The application that embeds Patchbay. The host defines source identities, authorizes client subscriptions, and handles its own connections, protocols, and stream transformations. Patchbay coordinates placement and resolves routes. |
| Cluster identifier, `cluster_id` | The opaque value shared by the members of one cluster. Patchbay uses it to verify the scope of peer messages and reservation tickets. |
| Node, `NodeId`, `NodeIncarnation` | A node is a running instance of the host. Its configured `NodeId` stays the same across restarts. Each process start gets a new `NodeIncarnation`, so the cluster can distinguish messages from the previous process. Give distinct nodes distinct `NodeId` values. |
| Worker endpoint, `PeerEndpoint` | Combines a stable node ID with a dial address and a TLS certificate DNS name. When A moves to another address, its certificate name still identifies A. |
| Worker enrollment and join | Enrollment records A's endpoint through the local shard-zero leader. Join makes a particular running copy, such as `a-first`, the current worker for A. Dialer lookup uses the address accepted by the worker roster. |
| Worker directory revision and cursor | Every recorded worker change occupies a numbered entry. A's last endpoint revision can be `1` while its last join is at `2`. A reader passing cursor `2` asks for changes after entry `2`. |
| Expected revision | The caller names the record it used to make a decision. A delayed address change based on revision `1` receives `STALE_REVISION` after the endpoint reaches revision `4`. |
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
| Worker membership, `PeerMembership` | The local roster combines bootstrap endpoints with revisioned endpoint and process records. An active worker can take new work. A draining worker keeps earlier bookings. The roster remembers retired incarnations. |
| Voter membership | Each shard's committed configuration identifies its current voters. Preconfigured spare replicas can catch up as learners before promotion. A replica's durable identity is tracked independently of the worker state, so a node can stop taking sessions and keep voting. |
| Home shard, `PeerShardMap` | The shard responsible for a key under the configured map. The map hashes source IDs, session IDs, and admission request IDs in distinct namespaces. The session shard records the booking and the request shard remembers the arguments and issued ticket. |
| Raft term, index, and quorum | The term numbers a leadership period and the index identifies a log position. A quorum is the majority of a shard's voters needed to commit a decision. With three voters, two can keep ordering decisions after one fails. |
| Bootstrap and seed | Bootstrap supplies a process's initial configuration. A newly enrolled worker can contact a pinned seed to obtain the initial shard layout and read the replicated directory. A replica starts with configured identity and durable storage. |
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

## Source Tree

`include/patchbay/` holds the public headers. `src/` holds the implementation used inside the library.

| Work You Are Tracing | Worked Example |
| --- | --- |
| Peer TLS, configured identities, and enrollment | [A's address changes while it keeps its node ID](GUIDE.md#enrollment-and-revisions) |
| Core state, count placement, binding, and capacity | [Alice and Bob compete for B's last slot](GUIDE.md#placement-and-admission) |
| Booking authority, RPCs, and recovery | [B's reservation reply goes missing](GUIDE.md#admission-retries) |
| Source records, adapters, observations, and directory updates | [A opens the camera and C takes over](GUIDE.md#source-ownership) |
| Subscription routing, relay checks, pools, and queues | [Alice and Bob share a relay on B](GUIDE.md#subscriptions-and-relays) |
| Replicated commands, shard selection, and SQLite storage | [Voters agree on changes and catch up after a restart](GUIDE.md#authority-and-quorum) |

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
| [src/core_client_admission.cpp](src/core_client_admission.cpp) | Reconciles booking retries, serializes work for one logical session, and releases the exact socket's subscriptions on close. |
| [src/core_sources.cpp](src/core_sources.cpp) | Registers and places sources, advances the source directory, and coordinates upstream authorization, dispatch, retirement, and handoff. |
| [src/core_state.hpp](src/core_state.hpp) | Holds the shared records, admission locks grouped by session, and the state gate that lets membership and subscription updates proceed under admission load. |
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
| [src/transport/peer_control_node.hpp](src/transport/peer_control_node.hpp), [src/transport/peer_control_node.cpp](src/transport/peer_control_node.cpp) | Own the listener, dialers, rosters, and local admission table. A worker lookup holds its dialer for the call and rebuilds it when the roster accepts a different address. Authority lookups use configured replica endpoints. |
| [src/transport/peer_control_service.hpp](src/transport/peer_control_service.hpp), [src/transport/peer_control_service.cpp](src/transport/peer_control_service.cpp) | Check exact processes and dispatch peer operations to the local admission table, relay reader, or shard. |
| [src/transport/peer_control_transport.hpp](src/transport/peer_control_transport.hpp), [src/transport/peer_control_transport.cpp](src/transport/peer_control_transport.cpp) | Open a peer listener and send control, relay, and Raft calls. Match replies to the expected process and operation. |
| [src/transport/peer_membership.hpp](src/transport/peer_membership.hpp) | Applies endpoint and process records to a local roster. If a committed change moves A's address, the roster checks the pinned certificate name and endpoint revision. It tracks retired worker incarnations independently. |
| [src/transport/worker_directory.hpp](src/transport/worker_directory.hpp) | Applies committed enrollment, join, drain, and departure commands in order. A peer catching up after revision `3` can read from cursor `3`. The same history restores endpoints and process records from a snapshot. |
| [src/transport/worker_endpoint_wire.hpp](src/transport/worker_endpoint_wire.hpp) | Converts A's endpoint between the directory and bootstrap wire records and the roster's node, address, and certificate name. |
| [src/transport/peer_relay_io.hpp](src/transport/peer_relay_io.hpp), [src/transport/peer_relay_wire.hpp](src/transport/peer_relay_wire.hpp) | Define the host reader and encode the relay's exact stream and process identities. |
| [src/transport/peer_relay_pool.hpp](src/transport/peer_relay_pool.hpp), [src/transport/peer_relay_pool.cpp](src/transport/peer_relay_pool.cpp) | Share a receiving relay and bound the queue for each local subscriber. |
| [src/transport/peer_booking_commands.hpp](src/transport/peer_booking_commands.hpp), [src/transport/nuraft_booking_machine.hpp](src/transport/nuraft_booking_machine.hpp) | Apply committed commands deterministically and serialize the applied authority state for Raft snapshots. Authority reads pass through the Raft log and require a quorum. |
| [src/transport/peer_raft_node.hpp](src/transport/peer_raft_node.hpp), [src/transport/peer_raft_node.cpp](src/transport/peer_raft_node.cpp) | Run local replicas, route each key to its home shard, and apply voter maintenance on the quorum-confirmed shard leader. |
| [src/transport/raft_entry_wire.hpp](src/transport/raft_entry_wire.hpp), [src/transport/raft_sqlite_storage.hpp](src/transport/raft_sqlite_storage.hpp), [src/transport/raft_sqlite_storage.cpp](src/transport/raft_sqlite_storage.cpp) | Preserve entry type, term, and payload across transmission. Store the vote, configuration, checkpoint, and log in SQLite. |
| [src/transport/peer_session_admission.hpp](src/transport/peer_session_admission.hpp), [src/transport/peer_session_admission.cpp](src/transport/peer_session_admission.cpp) | Implement `ClientSessionAdmission` using the replicated booking and local binding table. |
| [src/transport/peer_identity.hpp](src/transport/peer_identity.hpp) | Checks peer control identities against the TLS connection and configured membership, including the current incarnation for booking calls. |
| [src/transport/peer_tls.hpp](src/transport/peer_tls.hpp) | Builds listener and dialer credentials with mutual certificate verification and a TLS 1.3 minimum. |
| [src/transport/session_booking_wire.hpp](src/transport/session_booking_wire.hpp) | Converts complete reservation keys and known destination decisions between the admission table and the peer control messages. |
| [tests/admission.cpp](tests/admission.cpp) | Exercises delayed source observations, removal during acquisition, cluster-scoped tickets, and admission races for capacity, bind, and close through the public API. |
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
| [examples/telemetry](examples/telemetry/README.md) | Builds the standalone sensor example against the installed in-memory core and shows how a terminal dashboard and a CSV recorder share one remote relay demand. |

### Build and Repository Files

| File | Data or Operation |
| --- | --- |
| [CMakeLists.txt](CMakeLists.txt) | Declares the package version and C++20 core, installs its public headers and static library, and allows builds to enable transport, Raft, or regression tests. |
| [cmake/patchbay-config.cmake](cmake/patchbay-config.cmake) | Loads the exported targets when a separate application calls `find_package`. The chat example requests `cluster`, so a core-only install produces a missing-component error. |
| [.clang-format](.clang-format), [.clang-tidy](.clang-tidy), [.clangd](.clangd) | Configure source formatting, static checks, and editor analysis. The editor settings help find headers in the local checkout. CMake supplies the actual build options. |
| [.gitignore](.gitignore) | Keeps local outputs and scratch files out of the source inventory. |
| [LICENSE](LICENSE) | States the project's license terms. |
