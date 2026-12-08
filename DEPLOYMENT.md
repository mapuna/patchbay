# Patchbay Deployment on Linux

Patchbay runs inside a host application. Each Linux host runs a copy of that application with the installed `patchbay::cluster` component. The host accepts clients, opens sources and supplies relay callbacks. Patchbay uses a mutually authenticated gRPC listener for peer control, Raft traffic and stream relays. This listener is separate from the application's client and source connections. For a complete host that you can run from the terminal, use the [standalone chat guide](examples/chat/README.md#multiple-linux-hosts).

In the camera example, A needs a route to the camera, B needs a route to A's peer listener, and Alice needs a route to the application port serving her socket. The listener address tells the process where to accept a connection. The advertised peer address tells other workers where to dial. The certificate name identifies the node they expect to reach, and the worker incarnation distinguishes its current process. [Worker Identity](GUIDE.md#worker-identity) · [Peer Transport](GUIDE.md#peer-transport)

## Cluster Configuration

1. Build and install the cluster component on Linux, then build the host against `patchbay::cluster`. Ship the binaries and their runtime dependencies to each host, or build them on each host. [Networked runtime build](README.md#networked-runtime)
2. Choose one stable cluster ID and startup mode for the deployment. Give each process a stable `NodeId`, a unique advertised peer address and the same ordered endpoint and shard configuration. Use stable voter IDs within each shard. Run coordinator mode with one authority shard, or peer mode with the configured number of home shards. Set voter membership separately from the set of workers that can own sources or serve clients.
3. Set `ClusterOptions::listener` to the node's local bind address, such as `10.20.0.11:9120`. In every copy of `ClusterOptions::endpoints`, advertise that node as `alpha-raft.cluster.test:9120` and set its `certificate_dns` to `alpha-raft.cluster.test`. The peer address is what other processes dial. Use a unique DNS name per peer, with exactly one DNS subject alternative name on its certificate, equal to that name. Each peer presents its own certificate and private key for both server and client authentication and trusts the issuing CA through `ClusterTls`. Keep the CA private key on the signer. Keep the node's private key accessible only to the application account.
4. Give each voter its own persistent replica directory and durable voter incarnation. Use `ClusterStorage::CREATE` to provision a new replica and `ClusterStorage::REOPEN` with that same replica's directory and identity on restart. A worker that hosts zero voters needs no replica directory. Give each worker process a fresh worker incarnation and join it through `join_node()`. A replacement for an abruptly stopped worker needs the old incarnation retired before it can join. [Failed worker recovery](README.md#failed-worker-recovery)
5. Start enough voters for a majority in each shard, then start the remaining nodes. A process that also serves clients should wait for its worker join to succeed before accepting placement work. Verify the committed voter membership from each shard's quorum-confirmed leader with `read_local_authority()`, and exercise admission and a remote subscription from your host application.

The majority is `floor(V / 2) + 1` for a shard with `V` voting replicas. Three voters on three hosts can lose one voter and keep a majority. Two voters need both hosts. Use the worker and voter membership APIs when a running cluster needs to change. [Voter replacement](README.md#voter-replacement)

For IPv6, a listener or dial address can use a bracketed literal such as `[fd42:20::11]:9120`. Keep the peer's `certificate_dns` set to its certificate name when advertising an IP literal. A hostname can resolve through an A record, an AAAA record, or both. Each advertised address must lead to the same peer from every network that uses it. The host application's own sockets must also support the IP families used by its clients and origins. [Chat IPv4 and IPv6 setup](examples/chat/README.md#lan-addresses-and-ports)

## Seed-Based Worker Startup

Suppose C joins after A and B are already running. The operator provisions C with its own TLS certificate and key, then calls `enroll_worker` on the shard-zero leader with C's node ID, certificate DNS name, and dial address. The authorized application passes `0` as the expected revision for C's first enrollment. It retains the resulting revision for any later address change.

C starts with its own cluster ID and mode, a fresh worker incarnation, and a listener that peers can reach through the advertised address. Give C trusted CA roots and one or more pinned `ClusterSeed` entries for configured peers. Supply `seeds` in place of `endpoints` and `shards`. A seed checks C's identity, confirms its enrollment through shard zero, and returns the configuration needed to find the replicas. C calls `join_node()` to become active. If startup cannot confirm enrollment, retry the constructor after checking that a seed and a shard-zero majority are reachable. Consistent certificate names are required at the seed and worker endpoints. [Dynamic Worker Enrollment](README.md#dynamic-worker-enrollment)

Keep the configured replica addresses available between voters when a node that also hosts a voter changes its worker address. The worker update changes discovery, admission, and relay traffic for that worker. Use the voter maintenance operations to change which replica identities participate in the quorum.

## Multiple Hosts on One LAN

Give every node a stable LAN address and publish the peer names in internal DNS. For a small test, the same host entries on every machine work as well. This inventory uses one process per host and `9120/TCP` for Patchbay peers. Repeat the row pattern for each additional host and distribute the resulting cluster configuration to all nodes.

| Node | LAN IP | Advertised Peer Address | TLS DNS Name |
| --- | --- | --- | --- |
| `alpha` | `10.20.0.11` | `alpha-raft.cluster.test:9120` | `alpha-raft.cluster.test` |
| `beta` | `10.20.0.12` | `beta-raft.cluster.test:9120` | `beta-raft.cluster.test` |
| `gamma` | `10.20.0.13` | `gamma-raft.cluster.test:9120` | `gamma-raft.cluster.test` |

Allow peer connections between the configured nodes on the advertised peer port. Workers can relay directly to one another and contact authority replicas, so they need the advertised endpoints of the other workers and voters they can use. Open the application's ingress ports to their intended clients, and allow the source owners to reach the configured origins. If the application redirects a client to the worker selected by Patchbay, that worker's application endpoint must be reachable from the client's network. If the application proxies the client session instead, the proxy needs that route and must present the ticket at the selected worker.

## Nodes in Separate DMZs

Join the DMZs through an approved routed private network, such as a site-to-site VPN. Keep each DMZ's own subnet and give the peer interfaces nonoverlapping addresses that the other participating sites can route. For instance, a peer can use `10.90.1.11` in DMZ A, `10.90.2.11` in DMZ B, and `10.90.3.11` in DMZ C. Publish the corresponding peer DNS records inside the routed network. If a DNS name resolves differently at different sites, each answer must lead to the same peer and certificate identity.

| From | To | Permit |
| --- | --- | --- |
| Configured worker and voter addresses | Advertised Patchbay peer addresses | New TCP connections in either direction on the chosen peer port, with established return traffic. The gRPC connection carries authority, bookings and relays. |
| Approved client networks or an application proxy | The host application's ingress | The application's listener port and protocol. With direct admission tickets, include every worker that can serve those clients. |
| Hosts eligible to acquire a source | Approved source origins | The source protocol and port, plus any origin access the adapter requires to inspect or retire an attempt. |

Apply the same allowlists at the host and DMZ firewalls. Keep the peer listener private and let mutual TLS reach the peer process end to end. If a site uses address translation, give each peer a stable routed name and port, identify the source addresses as they appear at the receiving firewall, and test connections from every participating site. If forwarding is required, use TCP pass-through that preserves the peer TLS session. A shared endpoint that can reach an arbitrary backend cannot stand in for an individual peer identity.

Place voters so the loss of a DMZ leaves a majority in every shard that must remain available. With three voters, put one in each of three failure domains to tolerate losing any one. With only two DMZs, some DMZ holds enough votes that losing it costs quorum, regardless of cluster size. An affected shard needs a reachable majority to confirm new authority operations. An isolated source owner can still have an upstream connection, so complete recovery using origin-side retirement evidence before assigning a replacement.

Before accepting traffic, test DNS and TLS from each peer network, then test a remote viewer and a source across DMZs. Verify that relays stay connected through the tunnel and firewall for the expected session duration. Set the host application's `ClusterOptions::rpc_timeout` using measured cross-site latency and check the resulting behavior under delay and site loss. A TLS handshake confirms transport reachability and identity. The host's admission and relay tests also exercise cluster membership, quorum and application reachability.
