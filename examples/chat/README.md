# Patchbay Text Chat

Each user publishes a named text source and opens a separate viewer connection. Patchbay can assign Alice’s publisher to `alpha` and Alice’s viewer to `beta`. If Bob and Carol view Alice through `gamma`, that worker opens one relay from `alpha` and delivers the text to both viewers. Users choose which sources to follow and can subscribe to several at once.

`chat-origin` accepts publisher connections and records the opening and retirement of each worker’s upstream attempt. `chat-node` embeds the installed Patchbay library and drives source placement, viewer admission, local delivery and peer relay. `chat` is an interactive line-oriented terminal client. The example uses a public text catalog and a trusted demo network for application commands. The Patchbay connections between workers use mutual TLS. Text messages are live and ephemeral. Each worker offers 64 viewer slots, each viewer can follow up to 16 sources, and a message can contain up to 1,000 bytes of text.

Follow Alice's text from the origin to `alpha`, then across the relay to the viewers on `gamma`. The publisher name is the source ID in this example. Each viewer has a session generation and a capacity slot on its serving worker. [Source Ownership](../../GUIDE.md#source-ownership) · [Placement and Admission](../../GUIDE.md#placement-and-admission) · [Subscriptions and Relays](../../GUIDE.md#subscriptions-and-relays)

## Build

Build and install Patchbay 0.4.0 with its cluster component. Configure the chat separately against that install prefix. The example requires Linux, CMake, C++20 and the same dependency toolchain as the installed library.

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

## Scripted Scenarios

```sh
python3 examples/chat/run_demo.py --bin build/chat
python3 examples/chat/run_demo.py --bin build/chat --ip-family ipv6 --ip-family dual
```

The first command uses IPv4-only application and authority networks. The second repeats the scenarios on IPv6-only and dual-stack networks. The dual-stack run connects to the origin over IPv6 and to the published worker ports over IPv4. The IPv6-only override requires Compose 2.33.1 and Docker Engine 28.0 or later. [Compose 2.33.1 release](https://github.com/docker/compose/releases/tag/v2.33.1) · [Docker Engine 28 release notes](https://docs.docker.com/engine/release-notes/28/)

For an interactive IPv6-only deployment, set `CHAT_ORIGIN_PUBLISH_ADDRESS` and `CHAT_PUBLISH_ADDRESS` to `[::1]`. Add `-f examples/chat/compose.ipv6.yaml` after `-f examples/chat/compose.yaml` in each Compose command, including `down`.

The script runs the terminal client on one worker and the distributed scenario in both startup modes. It checks that Alice’s publishing and viewing can land on different workers, that two viewers share a relay, and that revoking Bob’s subscription leaves Carol’s delivery intact. It removes the viewer worker from the application network and checks that the terminal reconnects through a different worker, restores its subscriptions and continues receiving the original upstream. Finally it isolates Alice’s source owner from the authority while keeping its origin connection intact. The origin log shows the old attempt close before the new owner opens a distinct stream instance. CTest also checks that a stalled reader overruns its bounded queue while a fast reader continues.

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
| [chat_state_test.cpp](chat_state_test.cpp), [run_demo.py](run_demo.py), [compose.yaml](compose.yaml) | Exercise wire framing, slow readers, placement, relay sharing, revocation, reconnect and source handoff. |
| [CMakeLists.txt](CMakeLists.txt) | Builds the three executables and the queue and wire test against the installed cluster package. |
