# Patchbay Anonymity Extension

A Patchbay application can add packet mixing to its transport by linking `patchbay::anonymity`. The chat example uses it for live private rooms and direct messages. Cluster placement, admission and media relay use their existing targets and peer protocol. The optional component uses libsodium and OpenSSL 3.5 or newer.

## Packet Mixing

Suppose Alice sends Bob a message just before Carol sends Dan a message. A relay that forwards on arrival lets someone watching both sides compare the two bursts. A Patchbay mix gives each packet its own random wait. Carol's packet can leave first. Each link also has a separate send clock. At a send opportunity, the peer forwards an eligible packet or creates cover for that link. A quiet link can carry packets even when neither Alice nor Carol is typing. Independent delays and cover traffic are used in Loopix and the Nym mix network. [Loopix paper](https://www.usenix.org/conference/usenixsecurity17/technical-sessions/presentation/piotrowska) · [Nym mixnet documentation](https://nym.com/docs/network/mixnet-mode/mixing)

Alice's terminal chooses two distinct forwarding peers independently for each upload. It starts with the packet for the delivery service, wraps it for the second peer, then wraps that packet for the first peer. Each peer authenticates and removes one layer. It reads the next configured hop and fills the unused tail with fresh random bytes. The encrypted bytes on each link differ. Cover uses an authenticated drop instruction for the receiving peer. A replay uses the same authenticated encapsulation even if someone edits the unused tail. Peers remember accepted encapsulations until expiry, bounded by the size of the replay table. The replay table is in memory. [Packet Codec](src/anonymity/packet.cpp) · [Peer Scheduling](src/anonymity/peer.cpp)

The layer uses ML-KEM-768 from OpenSSL and XChaCha20-Poly1305 from libsodium. The sender authenticates the route directory out of band. The directory pins each peer's public key and a unique operator label. Real operator independence depends on deployment. The chat ratchets run inside the innermost layer using the existing chat keys. [OpenSSL ML-KEM](https://docs.openssl.org/3.5/man7/EVP_PKEY-ML-KEM/)

## Shared Chat Feed

The delivery service opens the innermost layer, checks the upload token and forwards the opaque slot through the Patchbay cluster under its provisioned publisher alias. Each enrolled alias has a fixed publishing interval. The service sends a cover slot when its queue for that alias is empty. Workers and the origin connect only to the internal components of the deployment.

Every terminal gets the same signed bulletin with 16 slot positions, including padding for unused positions. Alice's upload to Bob creates no separate download request for Bob. He reads the same positions as Carol and Dan. His terminal can open the message because it has the right ratchet state. Relays mirror the shared bulletin and send it at a fixed interval to their connected clients. A terminal can rotate its download relay independently of its uploads and reconnect to another relay if its feed stalls. The bulletin's ML-DSA-65 signature and signed timestamp let clients reject forged or stale snapshots. No clients exchange a chat credential on the download connection.

## Operator Boundaries

| Component | Information Available |
| --- | --- |
| First forwarding peer | The incoming socket address, its own layer, and the next forwarding peer. |
| Intermediate forwarding peer | The preceding socket address and the delivery hop. Any public forwarder can serve as the first or the intermediate peer. |
| Entry serving the shared feed | The IPs of its connected readers and the signed ciphertext bulletin common to all readers. |
| Delivery service | The forwarding peers' addresses, provisioned upload tokens and publisher aliases, and cluster endpoints. |
| Patchbay workers and origin | The delivery service and publisher aliases used for the common feed. |
| Chat terminal | The public relay addresses, the delivery service's public keys and the invitation's keys and aliases. |

The first hop and the download relay can see a terminal's IP and online intervals. A stable delivery group can reveal its roster if the group coincides with a single room. Operators who collude, a global observer watching many sessions, or an active peer that drops or times its traffic can still make inferences. A compromised signing or private hop key changes the threat model. This format needs independent cryptographic review. The demonstrated scope is a small live cohort with pinned operators and bounded queues.

## Build and Qualification

Build and install Patchbay with `PATCHBAY_BUILD_ANONYMITY=ON` using the centralized vcpkg installation. A host can supply its own datagram I/O around `Peer`, `MixQueue` and `SendPacer`. The host serializes calls and supplies monotonic scheduling time and synchronized wall time for expiry.

```cmake
find_package(patchbay CONFIG REQUIRED COMPONENTS anonymity)
target_link_libraries(my_app PRIVATE patchbay::anonymity)
```

The chat adapter sends each 8 KiB cell as eight 1,041-byte UDP datagrams to fit below the IPv6 minimum MTU after headers. Each send gets a fresh transfer ID for that hop. The receiver accepts out-of-order segments and expires incomplete transfers after two seconds. UDP loss, restarts and a full or expired queue can lose messages. The download side repeats signed bulletins at fixed intervals.

Use the chat Compose runner to verify private room and direct delivery, check that two entry peers publish common signed records, inspect the service network boundaries, and stop the delivery service to test loss of the signed feed. [Chat Mix Setup](examples/chat/README.md#mixnet-setup)

Comparing the protection with Nym requires traces from both sides under the same workloads and observer model. Use direct chat, randomized hopping and the mix mode with matched candidate counts. Report how often the observer's first guess matches the actual sender and recipient, along with chance accuracy, loss, median and 95th-percentile delivery times, and idle and active bandwidth. Vary the level of cover, cohort size, observation time and operator overlap. The Compose checks establish the traffic format, delivery and topology. A controlled trace comparison is still needed to measure a global observer's success.
