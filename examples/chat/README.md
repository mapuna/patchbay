# Patchbay Text Chat

Each chat terminal publishes a text source and opens a separate viewer connection. Patchbay can assign Alice’s publisher to `alpha` and Alice’s viewer to `beta`. If Bob and Carol view Alice through `gamma`, that worker opens one relay from `alpha` and delivers the text to both viewers. The public mode uses a name for each source and lets users choose which sources to follow. The private mode uses random source aliases and gives each device the same set of sources to follow.

`chat-origin` accepts publisher connections and records the opening and retirement of each worker’s upstream attempt. `chat-node` embeds the installed Patchbay library and drives source placement, viewer admission, local delivery and peer relay. `chat` is an interactive line-oriented terminal client. The example uses a trusted demo network for application commands, and the Patchbay connections between workers use mutual TLS. Text messages are live and ephemeral. Each worker offers 64 viewer slots, and each viewer can follow up to 16 sources.

Follow Alice's text from the origin to `alpha`, then across the relay to the viewers on `gamma`. Her publisher name or random alias is the source ID. Each viewer has a session generation and a capacity slot on its serving worker. [Source Ownership](../../GUIDE.md#source-ownership) · [Placement and Admission](../../GUIDE.md#placement-and-admission) · [Subscriptions and Relays](../../GUIDE.md#subscriptions-and-relays)

## Chat Scenarios

A private delivery group is the set of devices that all follow the same publisher aliases. It can carry several conversations with different members. A private room is the subset invited to read and send room messages.

| Scenario | Current Behavior |
| --- | --- |
| Public Text Chat | Named publishers appear in a public source catalog. Two users can follow each other, or several viewers can follow one publisher. Viewers can subscribe and unsubscribe. The text is plaintext, with a limit of 1,000 bytes per message. |
| Private One-to-One Chat | Any pair of invited devices in the same delivery group can exchange end-to-end encrypted direct messages in both directions. A delivery group can be provisioned without rooms. |
| Private Group Chat | An invite-only room lets each sender encrypt and sign a message once. All authorized members can open the same ciphertext. Devices outside the room receive the same publisher slots and lack the room keys. |
| Overlapping Private Rooms | A delivery group can include 2 to 16 devices and up to 16 rooms. A terminal can switch between its rooms and direct conversations without changing its subscriptions. |
| Private Chat Through an Entry Relay | `--anonymous` takes the entry address and gateway credentials. The origin and workers see the gateway's network address, and the gateway keeps worker names and addresses out of terminal replies. |
| Randomized Peer Hopping | With `CHAT_PRIVACY_MODE=peer-hopping`, the same private terminal moves its publisher and viewer independently among four eligible peers. Each peer can accept entries and serve attachments. |
| Mixed Private Chat | With `CHAT_PRIVACY_MODE=mixnet`, each upload goes through two randomly chosen mix peers. Every terminal receives the same signed feed. The delivery service keeps the workers' endpoints private. |
| Viewer Recovery | A terminal can reconnect its viewer to another worker and restore its subscriptions while the process and its publisher remain running. |
| Private Message Validation | The ratchets accept bounded reordering and reject replays, tampering, and forged room senders. Fresh invitations can exclude a removed member from future room messages. |

## Build

Chat example 0.6.0 requires exactly Patchbay 0.4.0 with its cluster component. Build and install that library, then configure the chat separately against the install prefix. For mixnet mode, build the SDK from the chat 0.6.0 checkout with its optional anonymity component. The example requires Linux, CMake, C++20 and the same dependency toolchain as the installed library.

```sh
cmake -S . -B build/patchbay \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  -DVCPKG_MANIFEST_MODE=OFF -DCMAKE_BUILD_TYPE=Release \
  -DPATCHBAY_BUILD_PEER_RAFT=ON
cmake --build build/patchbay --config Release --parallel
cmake --install build/patchbay --config Release --prefix "$PWD/build/install"

cmake -S examples/chat -B build/chat \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  -DVCPKG_MANIFEST_MODE=OFF -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH="$PWD/build/install"
cmake --build build/chat --config Release --parallel
ctest --test-dir build/chat --output-on-failure
```

## Interactive Session

Use the Compose file to start the origin and three workers. The test credential generator creates a CA and one key and certificate for each worker in a new private directory. Start two or more terminals after the worker logs show `READY`.

```sh
export CHAT_BIN="$PWD/build/chat"
export CHAT_CERTS="$PWD/build/chat-certs"
export CHAT_UID="$(id -u):$(id -g)"
export CHAT_MODE=peer
python3 examples/chat/run_demo.py --certs "$CHAT_CERTS"
docker compose -f examples/chat/compose.yaml up -d origin alpha beta gamma
docker compose -f examples/chat/compose.yaml logs -f alpha beta gamma
```

```sh
# alice publishes through alpha and views through beta
docker compose -f examples/chat/compose.yaml exec origin \
  /demo/chat origin:9100 beta:9110,alpha:9110 Alice alpha beta

# bob publishes through beta and views through gamma
docker compose -f examples/chat/compose.yaml exec origin \
  /demo/chat origin:9100 beta:9110,alpha:9110 Bob beta gamma

# carol views through gamma and can share bob's relay for alice
docker compose -f examples/chat/compose.yaml exec origin \
  /demo/chat origin:9100 beta:9110,alpha:9110 Carol gamma gamma
```

In Alice’s terminal type `/sub Bob`. In Bob’s and Carol’s terminals type `/sub Alice`. Lines without a leading slash publish text. Use `/list` to find sources, `/unsub NAME` to stop following one, `/where` to see the current viewer worker and `/quit` to close both connections. The optional last two arguments constrain the initial placement. Omit them to let Patchbay choose from eligible workers by count. If the viewer socket breaks, the terminal requests a new session generation and replays its subscriptions. The publisher socket has its own lifetime.

To run in coordinator mode, stop the deployment, set `CHAT_MODE=coordinator` and start fresh containers. Use `docker compose -f examples/chat/compose.yaml down` to stop the demo.

## Private Chat

Build the same example with `-DPATCHBAY_CHAT_PRIVATE=ON` in the chat CMake command above. The private client requires libsodium and OpenSSL 3.5 or later from the central vcpkg toolchain. The origin and workers use the same commands as the public demo and accept the larger private slots introduced in chat 0.5.0.

Choose a device to provision invitations away from the cluster. The command below creates four one-use invitations in a new directory. The first room contains devices 1, 2, and 3. The second contains devices 2 and 4. Every pair of devices in this delivery group can also exchange direct messages.

```sh
build/chat/chat --provision invites 4 1,2,3 2,4
```

Deliver each invitation to its intended device in person or over an authenticated channel with post-quantum confidentiality. The provisioner knows all initial keys, so the participants must trust it. Keep each invitation in a directory owned by its recipient with file mode `0600`. The client consumes the file when it opens the invitation. Avoid retaining copies or backups. The client keeps ratchet state in memory and needs fresh invitations for the group after a terminal restarts. When adding or removing members, stop the old sessions and provision the new roster. A removed member can keep any old keys or plaintext they saved.

After the origin and workers are running, start one terminal per invited device. These sample addresses refer to the [multi-host deployment](#multiple-linux-hosts). Supply the device's own invitation file and omit the last two arguments to let the cluster choose eligible publishing and viewing workers.

```sh
build/chat/chat --private alpha.chat.test:9100 beta.chat.test:9110,alpha.chat.test:9110 \
  /path/to/1.invite alpha beta
```

Run `/rooms` to list the rooms in your invitation. Use `/room 1` to choose a room, `/dm 4` to choose a device, or `/quit` to close the terminal. A line of up to 701 bytes is queued for the selected destination. After the terminals are connected, device 1 can speak to devices 2 and 3 in room 1, and device 4 can hear device 2 in room 2. Your terminal keeps following all four publishers when you switch conversations. Delivery is live, so messages sent while a viewer is offline can be lost. A recovering viewer reopens its worker connection and follows the same publishers.

### Ratchet Keys

In a direct conversation, every message gets a one-use key. When a reply arrives with a fresh ML-KEM-768 exchange, the recipient incorporates the new shared secret into the root key and establishes a new sending chain for its own next reply. The direct-message profile has no classical DH or classical key-exchange fallback. It uses the existing vcpkg OpenSSL provider for ML-KEM-768 and libsodium for HKDF-SHA-256, HMAC-SHA-256, and XChaCha20-Poly1305. This is the Patchbay wire format, with its own invitation and slot versions. [ML-KEM in OpenSSL](https://docs.openssl.org/3.6/man7/EVP_PKEY-ML-KEM/)

In a room, each sender advances a separate message-key chain, encrypts once, and signs with an ML-DSA-65 key. The receivers share that sender's chain and have only the public key for checking signatures. A leaked room chain can expose later messages from that sender until fresh invitations establish new keys. Both ratchets keep at most 128 skipped keys per receiver for reordering. [ML-DSA in OpenSSL](https://docs.openssl.org/3.6/man7/EVP_PKEY-ML-DSA/)

### Privacy Scope

For each connected publisher, four slots per second carry 4,096 bytes each, encoded as 8,192 hex characters by the text framing. A slot carries an encrypted message, encrypted direct-channel setup, or random cover bytes. Suppose device 1 sends a room message to devices 2 and 3 while device 4 belongs to a different room. All four devices follow the same set of feeds. The cluster sees a slot from device 1's publisher alias. The room and recipient are inside the encryption. The same subscriptions and slot sizes also carry direct messages. This gives conversations cover against passive observation while devices stay connected independently of what they are discussing. If a room contains everyone in the delivery group, observing that group can reveal the room roster.

In the direct LAN mode (`--private`), the terminal connects directly to the origin to publish. The origin sees the client's network address and publisher alias. The terminal connects directly to a serving worker to receive, so that worker sees the client's network address, viewer session, and subscribed aliases. An operator with access to both sides can correlate those observations with connection times and retries. In both private modes, authorized recipients see sender device numbers, and the offline provisioner knows the membership and initial keys. [Publisher and Viewer Connections](chat_client.cpp) · [Terminal Display](chat_private.hpp) · [Invitation Provisioning](chat_private_invite.hpp)

The direct LAN terminal knows the configured origin and ingress addresses. It learns the serving worker's address and node ID from the admission ticket, dials that address, and displays the worker's name. Publisher registration returns the publisher's assigned worker, and subscription route replies name the source owner. These values are visible in the application protocol even when a terminal hides a diagnostic from view. The split-entry deployment changes who can see these fields. [Admission Ticket](chat_wire.hpp) · [Worker Replies](chat_node.cpp) · [Network Anonymity and Hidden Workers](#network-anonymity-and-hidden-workers)

The private terminal and the application services use the example's trusted network. Workers authenticate one another with mutual TLS. The privacy model assumes honest forwarding, confidential invitations, and uncompromised terminals.

### Private Test Scenarios

The private suite runs six Compose scenarios with four disposable client containers and three workers. Each cluster mode, coordinator and peer, runs over IPv4-only, IPv6-only, and dual-stack networks. The suite exercises two overlapping rooms, bidirectional direct messages, fixed-size opaque slots, and room delivery after viewer failover. CTest exercises tampering, replay, sender forgery, delayed and reordered messages, and exclusion after rotation. [Private Compose Suite](run_private_demo.py) · [Ratchet Tests](chat_ratchet_test.cpp)

```sh
python3 examples/chat/run_private_demo.py --bin build/chat \
  --ip-family ipv4 --ip-family ipv6 --ip-family dual
```

## Scripted Scenarios

```sh
python3 examples/chat/run_demo.py --bin build/chat
python3 examples/chat/run_demo.py --bin build/chat --ip-family ipv6 --ip-family dual
```

The first command uses IPv4-only application and authority networks. The second repeats the scenarios on IPv6-only and dual-stack networks. The dual-stack run connects to the origin over IPv6 and to the published worker ports over IPv4. The IPv6-only override requires Compose 2.33.1 and Docker Engine 28.0 or later. [Compose 2.33.1 release](https://github.com/docker/compose/releases/tag/v2.33.1) · [Docker Engine 28 release notes](https://docs.docker.com/engine/release-notes/28/)

For an interactive IPv6-only deployment, set `CHAT_ORIGIN_PUBLISH_ADDRESS` and `CHAT_PUBLISH_ADDRESS` to `[::1]`. Add `-f examples/chat/compose.ipv6.yaml` after `-f examples/chat/compose.yaml` in each Compose command, including `down`.

The public suite runs nine Compose scenarios across the three address configurations. Each includes a single-worker terminal run, a coordinator cluster, and a peer cluster. The cluster scenarios check that Alice’s publishing and viewing can land on different workers, that two viewers share a relay, and that revoking Bob’s subscription leaves Carol’s delivery intact. The script removes the viewer worker from the application network and checks that the terminal reconnects through a different worker, restores its subscriptions and continues receiving the original upstream. It also isolates Alice’s source owner from the authority while keeping its origin connection intact. The origin log shows the old attempt close before the new owner opens a distinct stream instance. CTest checks that a stalled reader overruns its bounded queue while a fast reader continues. [Public Compose Suite](run_demo.py) · [Chat State Tests](chat_state_test.cpp)

## Network Anonymity and Hidden Workers

Set `CHAT_PRIVACY_MODE=split-proxy` or `CHAT_PRIVACY_MODE=peer-hopping` before running `bash examples/chat/deploy_private_chat.sh`. The command selects the Compose topology from the environment. The terminal uses the same variable to select the attachment protocol. Split proxy is the default. To switch an existing Compose project, run `down` with its current mode and then start it with the new mode. Use different Compose project names to run both at once. [Peer Hopping](#randomized-peer-hopping)

An entry relay accepts terminal connections and forwards each byte stream to one configured gateway. The terminal and gateway authenticate each other through the relay using TLS 1.3 with ML-KEM-768 for key establishment and ML-DSA-65 certificates. The relay sees the terminal's network address and the gateway's address. The gateway sees the relay's address, authenticates an enrolled device, and manages its publisher and viewer connections to the cluster. The origin and workers see the gateway's connections. Worker addresses, tickets, route replies, and registration diagnostics stay on the gateway side. [Entry Relay](chat_entry.cpp) · [TLS Policy](chat_privacy_tls.hpp) · [Chat Gateway](chat_gateway.cpp)

Suppose Alice, Bob, Carol, and Dan use the same entry relay. Alice sends Bob a direct message inside her usual fixed-size slot. The relay forwards the TLS bytes without seeing Alice's publisher alias. The gateway sees the alias and the slot, and Bob's terminal has the chat key that opens the message. Carol and Dan receive slots from the same publishers on the same schedule. If Bob's viewer worker fails, the gateway admits Bob's viewer to another worker and restores all of its subscriptions. Bob keeps the same connection to the entry and receives cover for missing slots during the interruption. Messages missed during a worker outage are lost.

In steady state the terminal sends one 4,096-byte slot every 250 ms. At each tick the gateway sends one slot per publisher, in the order recorded at provisioning. A feed with no slot ready gets fresh random cover bytes. The gateway holds at most four pending slots per feed and discards stale slots. These sizes describe application records. Congestion, scheduling, and TLS framing affect packets observed on the network. [Gateway Protocol](chat_privacy_protocol.hpp)

The gateway uses a device's enrolled certificate and the roster to identify its publisher and feeds. The roster lists the delivery group's aliases. Room membership and room or direct-message keys stay in the invitations handed to the terminals. The gateway authenticates the same device certificate across connections, so it can associate repeat connections with that device's alias. The entry sees client IP addresses and timing. Deploy the entry and gateway under separate operators and keep the origin and worker endpoints off the client network. Colluding operators, an observer who sees both links, and active delays or interruptions can still correlate connections.

The terminal closes the private session when the entry, gateway, or publisher connection is lost. It reports a generic error and leaves cluster connections to the gateway. Restart with a fresh invitation. `--private` remains available for the direct LAN deployment and must be chosen explicitly.

### Split-Entry Setup

Build with `-DPATCHBAY_CHAT_PRIVATE=ON`. The example adds `chat-entry` and `chat-gateway`. The commands below generate short-lived certificates, a gateway roster, and four invitations for a local demo. Use the `openssl` executable from central vcpkg for the ML-DSA certificates. The `signer` directory contains CA keys. Keep it off the entry, gateway, and terminal machines. The `gateway` directory contains the gateway credentials, the device CA certificate, the public device certificates, and the alias roster. Give each device only its own `deviceN` directory.

```sh
export CHAT_BIN="$PWD/build/chat"
export CHAT_UID="$(id -u):$(id -g)"
export CHAT_MODE=peer
export CHAT_CERTS="$PWD/build/private-deployment/workers"
export CHAT_GATEWAY="$PWD/build/private-deployment/gateway"
python3 examples/chat/run_anonymous_demo.py --bin "$CHAT_BIN" \
  --openssl "$VCPKG_ROOT/installed/x64-linux/tools/openssl/openssl" \
  --prepare "$PWD/build/private-deployment"

docker compose -f examples/chat/compose.yaml -f examples/chat/compose.privacy.yaml \
  up -d origin alpha beta gamma entry gateway
docker compose -f examples/chat/compose.yaml -f examples/chat/compose.privacy.yaml \
  port entry 9443
```

The port command prints the entry address. Use that address in the terminal command below. The gateway name is checked against the gateway certificate. The terminal dials the entry address, so this certificate name needs no client-side DNS record. Use each device's own files in a separate terminal. For separate operators, configure the entry with only the gateway transit endpoint. Configure the gateway with the internal origin and the exact advertised application endpoints for all eligible workers.

```sh
device="$PWD/build/private-deployment/device1"
build/chat/chat --anonymous ENTRY-ADDRESS gateway.chat.test \
  "$device/gateway-ca.crt" "$device/device.crt" "$device/device.key" \
  "$device/chat.invite"
```

The privacy override publishes only the entry port. It places the entry and gateway on a transit network and gives the gateway access to the worker application network. The workers continue to use a separate authority network. Run `down` with the same two Compose files to stop the deployment. For a two-host deployment, allow remote terminals to reach the entry port and keep the origin and workers on private networks. [Compose Privacy Override](compose.privacy.yaml)

### Split-Entry Tests

The test suite starts four terminals, the entry, the gateway, a publisher origin, and three workers. It checks the socket peer addresses at each hop, sends room and direct messages, removes a viewer worker, and checks delivery after failover through the same entry connection. It also checks TLS identity, device enrollment, record boundaries, and a disconnected gateway. [Split-Entry Test Suite](run_anonymous_demo.py)

```sh
python3 examples/chat/run_anonymous_demo.py --bin build/chat \
  --openssl "$VCPKG_ROOT/installed/x64-linux/tools/openssl/openssl" \
  --ip-family ipv4 --ip-family ipv6 --ip-family dual
```

## Randomized Peer Hopping

In peer-hopping mode, each peer has a public entry service, a private publisher origin, and a private attachment listener alongside its Patchbay worker. The terminal uses two encrypted attachments, one for publishing and one for viewing. The first hop sees the terminal's IP address and the chosen forwarding route. The terminal verifies the selected serving peer's certificate pin before it sends a grant. The serving peer sees the entry's address, the short-lived grant, and the temporary feed names. The terminal keeps the room and direct-message keys and the association between chat senders and the temporary feed names. Give the two roles distinct operators for each attachment. A four-container Compose topology demonstrates the network boundaries on one host. [Peer Topology](compose.peer-hopping.yaml) · [Private Attachments](chat_peer_terminal.hpp)

Suppose Alice enters through A and D owns her publisher. Alice's terminal can move the publisher from D to B while Bob keeps receiving through C. D retires its old upstream attempt. Patchbay waits for that attempt to be confirmed inactive before it assigns the same feed to B. Bob can also move his viewer without moving Alice's publisher. Both terminals keep their chat keys and use the same cover schedule. Messages can be lost while a source or viewer moves. If a publisher's old origin is unreachable, same-epoch takeover waits for evidence that the old source attempt is inactive. The next routing epoch provides a fresh feed name. [Source Handoff](../../GUIDE.md#source-ownership)

Each attachment chooses its next serving peer at random from the available route list, excluding the previous serving peer. `CHAT_HOP_SECONDS` sets the lower bound of a randomized wait. The terminal samples a delay from that value through one second below twice that value. The default is 60 seconds. `CHAT_ENTRY_HOP_SECONDS` applies the same rule to first-hop changes and defaults to `0`, which disables scheduled entry changes. Failed attachments can still try another first hop. Set `CHAT_HOP_SECONDS=0` for manual serving hops. Use `/hop publisher`, `/hop viewer`, or `/hop entry` to request a randomized move. Both roles send and receive the same size records for their delivery group, with cover in the idle direction. Operators who collude or observers who watch both ends can still correlate timing.

The offline provisioner issues one-use attachment grants and a fresh random set of feed names in each time window. The peer makes a cluster-authority request to spend a grant once. The shared grant book contains hashes, temporary feed names, and expiry windows. Each terminal's wallet contains its own grants and the order in which to interpret the received feeds. A terminal restarts with a fresh invitation. Grants and their windows are finite in this demo, so provision a new deployment when they run out. Keep the signer and all terminal wallets off the peer hosts.

### Peer-Hopping Setup

Build with `-DPATCHBAY_CHAT_PRIVATE=ON`. Set `CHAT_PRIVACY_IPV4=false` and `CHAT_PRIVACY_IPV6=true` for IPv6-only deployment, or set both to `true` for dual-stack. Use the central vcpkg `openssl` executable when preparing certificates.

```sh
export CHAT_PRIVACY_MODE=peer-hopping
export CHAT_BIN="$PWD/build/chat"
export CHAT_UID="$(id -u):$(id -g)"
export CHAT_PEER_CONFIG="$PWD/build/peer-deployment"
python3 examples/chat/run_peer_hopping_demo.py --bin "$CHAT_BIN" \
  --openssl "$VCPKG_ROOT/installed/x64-linux/tools/openssl/openssl" \
  --prepare "$CHAT_PEER_CONFIG"
bash examples/chat/deploy_private_chat.sh up -d

while read -r entry pins; do
  address=$(bash examples/chat/deploy_private_chat.sh port "${entry%:*}" 9443)
  printf '%s %s\n' "$address" "$pins"
done < "$CHAT_PEER_CONFIG/entries.container" > "$CHAT_PEER_CONFIG/entries.host"
```

Give terminal 1 its own invitation and grant wallet, along with the public entry list and CA certificate. Use the matching `deviceN` directory in each other terminal. For deployments on separate hosts, provision an entry list containing the public entry addresses in place of the local port assignments.

```sh
device="$CHAT_PEER_CONFIG/device1"
build/chat/chat --anonymous "$CHAT_PEER_CONFIG/entries.host" peer.chat.test \
  "$device/peer-ca.crt" "$device/grants" "$device/chat.invite"
```

Use the same mode when running `bash examples/chat/deploy_private_chat.sh down`. The test runner provisions disposable credentials and checks publisher and viewer movement in the selected address families. [Peer-Hopping Tests](run_peer_hopping_demo.py)

## Mixed Private Chat

Alice's terminal wraps each upload for two randomly chosen forwarding peers and the delivery service. Each forwarding peer opens one layer and adds a random wait. The first peer can see Alice's IP address. It gets the next peer's address from its own layer. The delivery service authenticates an upload token behind both forwarding hops and handles the Patchbay publisher and viewer connections. It broadcasts a single signed feed to every terminal, including terminals outside Alice's room. They all receive the same opaque slots. Alice and the people in her room hold the keys to read them. [Anonymity Extension](../../ANONYMITY.md)

### Mixnet Setup

Add `-DPATCHBAY_BUILD_ANONYMITY=ON` to the library build above and reinstall it. Add `-DPATCHBAY_CHAT_PRIVATE=ON -DPATCHBAY_CHAT_MIX=ON` to the example build. Use the central vcpkg `openssl` executable to create the mix keys. The test provisioner creates four device invitations and three relay keys. Give each participant only their own invitation and token alongside the public route and verification files.

```sh
export CHAT_PRIVACY_MODE=mixnet
export CHAT_BIN="$PWD/build/chat"
export CHAT_UID="$(id -u):$(id -g)"
export CHAT_MIX_KEYS="$PWD/build/mix-deployment"
export CHAT_CERTS="$PWD/build/mix-workers"
openssl="$VCPKG_ROOT/installed/x64-linux/tools/openssl/openssl"
python3 -B examples/chat/run_demo.py --certs "$CHAT_CERTS"
python3 -B examples/chat/run_mix_demo.py --binary "$CHAT_BIN" \
  --openssl "$openssl" --prepare "$CHAT_MIX_KEYS"
bash examples/chat/deploy_private_chat.sh up -d

{
  printf '1 gateway - public/gateway.pem\n'
  id=2
  for relay in a b c; do
    address=$(bash examples/chat/deploy_private_chat.sh port --protocol udp "mix-$relay" 9443)
    printf '%s relay-%s %s public/%s.pem\n' "$id" "$relay" "$address" "$relay"
    id=$((id + 1))
  done
} > "$CHAT_MIX_KEYS/terminal.routes"
```

Open one terminal per device. Change `device1` to `device2`, `device3`, or `device4` in the other terminals. Pass the public TCP feed endpoints as one comma-separated argument. The terminal independently rotates its download peer and can switch if an entry stops sending fresh records.

```sh
device="$CHAT_MIX_KEYS/device1"
feeds=$(for relay in a b c; do
  bash examples/chat/deploy_private_chat.sh port "mix-$relay" 9443
done | paste -sd,)
"$CHAT_BIN/chat" --anonymous "$CHAT_MIX_KEYS/terminal.routes" "$feeds" \
  "$CHAT_MIX_KEYS/public/feed.pem" "$device/token" "$device/chat.invite"
```

For an IPv6-only host run, set `CHAT_PRIVACY_IPV4=false`, `CHAT_PRIVACY_IPV6=true`, and `CHAT_ENTRY_PUBLISH_ADDRESS='[::1]'` before starting Compose. Each 8 KiB upload cell travels in eight 1,041-byte UDP datagrams. The TCP bulletin serves live traffic and repeats signed snapshots. Keep the devices' and peers' clocks synchronized. Stopping the delivery service eventually closes the terminal when it can no longer obtain fresh signed records. Restarting a terminal requires a fresh invitation.

Use the same deployment variables with `bash examples/chat/deploy_private_chat.sh down -v`. The disposable runner below checks direct and room delivery in coordinator and peer modes, verifies shared bulletins and network isolation, and stops the delivery service to check how terminals disconnect.

```sh
python3 -B examples/chat/run_mix_demo.py --binary "$CHAT_BIN" \
  --openssl "$openssl" --mode both --family all
```

## Chat Roadmap

| Scenario | Work Remaining |
| --- | --- |
| Live Private Membership | Join or leave a running room, add a device, revoke an invitation, and rekey online after a roster change. A roster change currently requires fresh invitations. |
| Offline and Durable Chat | Store and forward messages, retain history, send delivery receipts, and resume after a terminal restart. Losing the publisher connection ends private publication. |
| Additional Chat Features | Direct messages across delivery groups, public encrypted rooms, accounts with linked devices, attachments, voice, and video. |
| Traffic Correlation and Nym Comparison | Compare Patchbay's mixnet with Nym under matched workloads and the same observer model. Use direct and peer-hopping chat as baselines. Measure sender–recipient matching accuracy, delay, loss, and idle and active bandwidth. [Evaluation Plan](../../ANONYMITY.md#build-and-qualification) |
| Deployment Qualification | Internet-facing abuse controls and operational qualification, independent review of the private chat format, a physical two-host private-chat VPN run, Android and BLE, and performance benchmarking. The private test results come from the Compose networks described above. |

## Multiple Linux Hosts

Build the three binaries using the [build instructions](#build). The same build can run on machines with compatible Linux runtimes. Run one `chat-node` per host and one `chat-origin` for the deployment. The example below places the origin on `alpha`. Users run `chat` from any approved client machine that can reach the origin and the worker addresses in admission tickets. Publishers and viewer sessions are independent of the physical machine running the terminal.

### LAN Addresses and Ports

Give each worker stable addresses from the IP families your LAN routes. Publish an A record for IPv4 and an AAAA record for IPv6, or add equivalent entries to `/etc/hosts` on the workers and trusted clients. For a dual-stack deployment, both records for a name must lead to the same worker. Replace the sample IPs with addresses on your LAN.

| Worker | IPv4 Address | IPv6 Address | Application Name | Peer TLS Name |
| --- | --- | --- | --- | --- |
| `alpha` | `10.20.0.11` | `fd42:20::11` | `alpha.chat.test` | `alpha-raft.chat.test` |
| `beta` | `10.20.0.12` | `fd42:20::12` | `beta.chat.test` | `beta-raft.chat.test` |
| `gamma` | `10.20.0.13` | `fd42:20::13` | `gamma.chat.test` | `gamma-raft.chat.test` |

| TCP Port | Destination | Allowed Initiators |
| --- | --- | --- |
| `9100` | `chat-origin` on `alpha` | Workers that access the origin and approved client hosts that publish text. |
| `9110` | The application listener on every worker | Approved client hosts. A terminal connects first to an ingress worker and then to the worker named in its ticket. |
| `9120` | The Patchbay listener on every worker | The other configured workers. Patchbay uses mutual TLS for Raft and relays. |

The application ports carry plain TCP. Both accept trusted demo commands, including origin retirement and worker-side access withdrawal. Limit access to the demo machines and participants authorized to operate the deployment. The worker listens on all available IPv4 and IPv6 interfaces, so apply the allowlist to both families on each host.

### Shared Worker Configuration and Certificates

Create `$HOME/patchbay-chat` on each worker. Save this Bash configuration as `$HOME/patchbay-chat/cluster.sh` on every worker and on the demo certificate signer. Add one tuple per additional host in the same order in every copy. Each newly provisioned deployment derives its voter IDs from that order. The example makes all listed workers voters. It uses one group in `coordinator` mode and the same voter set in both shards in `peer` mode. Two hosts require both votes. Three hosts keep quorum when one drops out.

```bash
chat_mode=peer
origin_host=alpha.chat.test
members=(
  alpha,alpha.chat.test:9110,alpha-raft.chat.test:9120
  beta,beta.chat.test:9110,beta-raft.chat.test:9120
  gamma,gamma.chat.test:9110,gamma-raft.chat.test:9120
)
```

Names use `host:port`. Enclose a literal IPv6 address in brackets, as in `[fd42:20::11]:9100` for the origin. A worker entry with a literal IPv6 peer address needs a fourth field for the certificate DNS name. For example, `alpha,[fd42:20::11]:9110,[fd42:20::11]:9120,alpha-raft.chat.test` tells clients and peers where to connect and tells peers which name to verify. With the three-field form, the peer hostname is the certificate name.

Use your private CA to issue each worker a certificate usable for client and server authentication, with that name as its sole DNS subject alternative name. For a short-lived demo, run the following on the signer in a new directory. It reads the roster and issues one certificate per worker with OpenSSL. [OpenSSL certificate commands](https://docs.openssl.org/3.0/man1/openssl-x509/)

```bash
(
  set -e
  umask 077
  source "$HOME/patchbay-chat/cluster.sh"
  mkdir "$HOME/patchbay-chat/ca"
  cd "$HOME/patchbay-chat/ca"

  openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
    -subj '/CN=Patchbay chat test CA' \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout root.key -out root.crt

  for member in "${members[@]}"; do
    node=${member%%,*}
    peer=${member#*,}
    peer=${peer#*,}
    if [[ $peer == *,* ]]; then
      dns=${peer##*,}
    else
      dns=${peer%:*}
    fi
    openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$node" \
      -keyout "$node.key" -out "$node.csr"
    printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$dns" \
      >"$node.ext"
    openssl x509 -req -in "$node.csr" -CA root.crt -CAkey root.key \
      -CAcreateserial -days 7 -extfile "$node.ext" -out "$node.crt"
  done
)
```

Install `root.crt` and that worker’s own `<node>.crt` and `<node>.key` in `$HOME/patchbay-chat/certs` on each worker. Keep the signer directory and CA private key on the signer. Give the worker account ownership of its key and mode `0600`. Terminals and the origin need no peer certificates.

### Worker Startup and Verification

From the checkout root on `alpha`, start the origin in its own terminal. The origin name must resolve on that host to the address it should bind.

```bash
source "$HOME/patchbay-chat/cluster.sh"
build/chat/chat-origin "$origin_host:9100"
```

From the checkout root on each worker, set `node` to the local ID in the shared file. Give this initial deployment its own state directory on each host. Save that directory with the worker's data.

```bash
source "$HOME/patchbay-chat/cluster.sh"
node=alpha  # use beta, gamma, or the local roster entry on the other hosts
build/chat/chat-node "$chat_mode" "$node" initial \
  "$HOME/patchbay-chat/state/$chat_mode" "$HOME/patchbay-chat/certs" \
  "$origin_host:9100" "${members[@]}"
```

Once the workers report `READY`, verify a peer connection from `alpha` to `beta`. Repeat with each remote peer as the destination and present the certificate for the worker running the command. This test checks the destination name, the trusted CA and TLS 1.3. It does not exercise the Patchbay RPCs. [OpenSSL TLS client commands](https://docs.openssl.org/3.0/man1/openssl-s_client/)

```bash
certs="$HOME/patchbay-chat/certs"
peer=beta-raft.chat.test
getent ahosts "$peer"
timeout 5 openssl s_client -brief -connect "$peer:9120" -servername "$peer" \
  -verify_hostname "$peer" -verify_return_error -CAfile "$certs/root.crt" \
  -cert "$certs/alpha.crt" -key "$certs/alpha.key" -tls1_3 -alpn h2 </dev/null
```

Run these commands in separate terminals, then use `/sub Bob` in Alice's session and `/sub Alice` in Bob's and Carol's sessions. Check `/where` and send text in each direction. Alice publishes through `alpha` and views through `beta`. Bob and Carol view through `gamma`. The `alpha` log should show one `RELAY Alice gamma …` entry for the stream they share.

```bash
build/chat/chat alpha.chat.test:9100 alpha.chat.test:9110,beta.chat.test:9110 Alice alpha beta
build/chat/chat alpha.chat.test:9100 beta.chat.test:9110,gamma.chat.test:9110 Bob beta gamma
build/chat/chat alpha.chat.test:9100 gamma.chat.test:9110,beta.chat.test:9110 Carol gamma gamma
```

Choose `chat_mode=coordinator` on every host before bringing up a separate coordinator deployment with its own state. The demo CLI is for a fixed roster. Use the library's membership APIs for changes to an existing cluster and preserve the voter IDs assigned at bootstrap. [Patchbay cluster configuration](../../DEPLOYMENT.md#cluster-configuration)

### Separate DMZs

Use the same roster, certificates and startup commands. Publish each name on an approved private route between sites, for example `10.90.1.11` for both `alpha` names in DMZ A, `10.90.2.11` for `beta` in DMZ B, and `10.90.3.11` for `gamma` in DMZ C. A routed site-to-site VPN can provide these routes. Clients can use an approved VPN or a trusted terminal host with access to the demo network. Give every worker a route to the origin and every participating terminal a route to the origin and each eligible viewer worker. A permit for the initial ingress alone leaves the terminal unable to follow tickets to other workers.

Apply the same three port rules across the DMZ and host firewalls. Restrict `9120/TCP` to configured peer addresses. Restrict `9100/TCP` and `9110/TCP` to the documented worker and trusted client flows over the private network. Where NAT is present, give each peer a distinct, stable reachable endpoint and keep the advertised chat port usable from the clients' network. If the site policy excludes shared trust for the demo operator commands, use separate chat deployments or an embedding application with authenticated ingress and authorization.

Verify the TLS and chat steps from each participating DMZ before testing an outage. The approved route must support long-lived streams and deliver peer RPCs within the example's fixed 350 ms deadline. The origin on `alpha` is a single dependency. Losing its site stops publishing in this example even if two of the three workers still form a quorum. A test that isolates a worker's peer traffic while keeping the origin reachable can exercise source handoff. [Patchbay across DMZs](../../DEPLOYMENT.md#nodes-in-separate-dmzs)

## Source Files

| File | Purpose |
| --- | --- |
| [chat_client.cpp](chat_client.cpp) | Runs the terminal, keeps publisher and viewer sockets separate, and restores subscriptions after a reconnect. |
| [chat_node.cpp](chat_node.cpp) | Registers and places sources, admits viewer sockets and delivers subscriptions through local or remote routes. |
| [chat_origin.cpp](chat_origin.cpp) | Hosts the named publishers and keeps at most one live upstream attempt per source. |
| [chat_media.hpp](chat_media.hpp) | Adapts an origin connection to Patchbay’s source and relay callbacks. |
| [chat_feed.hpp](chat_feed.hpp) | Gives each consumer an independent read cursor over a bounded set of text frames. |
| [chat_socket.hpp](chat_socket.hpp), [chat_wire.hpp](chat_wire.hpp) | Carry bounded text frames and encode the exact admission ticket. |
| [chat_private.hpp](chat_private.hpp), [chat_private_invite.hpp](chat_private_invite.hpp) | Wrap private messages and cover traffic in fixed-size slots, select a conversation locally, and provision one-use invitations. |
| [chat_ratchet.hpp](chat_ratchet.hpp), [chat_group_ratchet.hpp](chat_group_ratchet.hpp), [chat_ratchet_crypto.hpp](chat_ratchet_crypto.hpp) | Advance direct and room message keys using OpenSSL and libsodium primitives. |
| [chat_state_test.cpp](chat_state_test.cpp), [run_demo.py](run_demo.py), [compose.yaml](compose.yaml) | Exercise wire framing, slow readers, placement, relay sharing, revocation, reconnect and source handoff. |
| [chat_ratchet_test.cpp](chat_ratchet_test.cpp), [run_private_demo.py](run_private_demo.py) | Exercise the private ratchets, room and direct delivery, and viewer recovery. |
| [chat_entry.cpp](chat_entry.cpp), [chat_gateway.cpp](chat_gateway.cpp), [chat_privacy_backend.hpp](chat_privacy_backend.hpp) | Forward authenticated TLS through the entry and keep placement, subscriptions, and worker recovery behind the gateway. |
| [run_anonymous_demo.py](run_anonymous_demo.py), [compose.privacy.yaml](compose.privacy.yaml) | Provision and test the isolated entry, gateway, and worker networks. |
| [chat_mix.cpp](chat_mix.cpp), [chat_mix_links.hpp](chat_mix_links.hpp), [chat_mix_feed.hpp](chat_mix_feed.hpp), [chat_mix_terminal.hpp](chat_mix_terminal.hpp) | Run peers, route encrypted uploads, distribute the signed shared feed, and connect the existing private terminal. |
| [chat_mix_test.cpp](chat_mix_test.cpp), [run_mix_demo.py](run_mix_demo.py), [compose.mixnet.yaml](compose.mixnet.yaml) | Test datagram reassembly and exercise group and direct chat through separate relay and worker services with ephemeral credentials. |
| [CMakeLists.txt](CMakeLists.txt) | Builds the example and its tests against the installed cluster package. |

## Versioning

Chat 0.6.0 (`chat-v0.6.0`) adds the split-entry relay, randomized peer hopping, and the optional Patchbay mixnet. It requires Patchbay 0.4.0, whose workers use peer protocol 2. The mixnet uses its own packet format.

Chat 0.5.0 (`chat-v0.5.0`) started the example's independent release series with private rooms, one-to-one messages, and cover traffic. The invitation and slot formats have their own versions.
