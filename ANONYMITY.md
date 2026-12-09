# Patchbay Anonymity Extension

Patchbay applications can opt into an anonymity transport built from Patchbay peers. The chat example is the first planned consumer. Deployments that need predictable streaming latency can use the core or cluster library on its own. The extension has its own build target and dependency.

## Packet Mixing

Suppose Alice sends Bob a message and Carol sends Dan a message a moment later. If each message creates a distinct burst on its way in and out, an observer can try to match the bursts, even if the messages are encrypted and Alice changes entry peers. In the proposed transport, a peer gives each incoming packet its own random delay. Carol's packet can become ready before Alice's. The peer has a separate send clock and sends cover traffic when there is no ready packet. An idle slot and a real message should look alike on the wire. Independent delays and cover traffic are also central to the published Loopix and Nym designs. [Loopix paper](https://www.usenix.org/conference/usenixsecurity17/technical-sessions/presentation/piotrowska) · [Nym mixnet documentation](https://nym.com/docs/network/mixnet-mode/mixing)

Any participating Patchbay peer can forward mixed traffic. Clients select a path through peers, using authenticated peer information and avoiding multiple hops operated by the same party where possible. The first peer can see Alice's IP address. Its packet header should reveal only the information that peer needs for forwarding, such as the next hop. Chat credentials, room membership, and delivery information belong inside encryption for the intended audience. The client-facing endpoint list should contain forwarding endpoints only. Patchbay worker endpoints and placement data should stay on the private side.

## Scheduling Library

The first implementation provides `MixQueue` and `SendPacer`. `MixQueue` holds a bounded number of fixed-size 2 KiB cells. Each accepted cell gets an independently sampled delay. `SendPacer` provides independently sampled send opportunities whether or not data is queued. At each opportunity, a host can take a ready cell or supply a cover cell. The host supplies monotonic time and serializes access. A missed timer causes one send opportunity and a fresh sample, which prevents bursts of catch-up traffic after a stalled event loop. The 2 KiB size is a scheduler choice. Wire overhead, fragmentation, and the final packet size remain design decisions.

Build and install Patchbay with `PATCHBAY_BUILD_ANONYMITY=ON` and use libsodium from the centralized vcpkg installation. Link the extension explicitly in the host.

```cmake
find_package(patchbay CONFIG REQUIRED COMPONENTS anonymity)
target_link_libraries(my_app PRIVATE patchbay::anonymity)
```

The public header is `<patchbay/anonymity/mixer.hpp>`. This component schedules opaque bytes. Chat continues using its existing transports. The scheduler alone provides no network anonymity.

## Peer Transport

The next transport slice needs authenticated per-hop packet layers so adjacent links carry different ciphertext, authenticated peer selection, replay rejection, and cover cells that share the same wire format as data. A multi-peer experiment should exercise sending and receiving while clients are idle, submitting messages, fetching messages, and reconnecting. Otherwise, a receive burst or fast retry can reveal the relationship that outbound mixing was meant to hide. Queue saturation needs bounded memory and a retry policy that keeps the send clock independent of the application. Capture tests must also cover acknowledgments, connection setup, and recovery behavior.

## Anonymity Evaluation

Start with a passive observer who can see packet sizes, directions, and timestamps on the links near both clients. In a controlled deployment, compare direct chat, randomized peer hopping, and the mix transport under the same offered load. Record how often an observer's first guess matches the real sender and receiver, alongside the chance baseline for the available candidates. Include sparse traffic, long observation windows, repeated conversations, loss, and reconnects. Report median and 95th-percentile delivery time, delivery success, and bytes sent per idle and active client. Repeat the experiment with colluding or actively disruptive relays before making claims about those capabilities. Treat results as specific to the workloads, network size, operator diversity, and adversaries tested. Nym is a reference for the protection to measure. A comparison needs evidence from comparable conditions.
