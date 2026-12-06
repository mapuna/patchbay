# Patchbay Text Chat

Each user publishes a named text source and opens a separate viewer connection. Patchbay can assign Alice’s publisher to `alpha` and Alice’s viewer to `beta`. If Bob and Carol view Alice through `gamma`, that worker opens one relay from `alpha` and delivers the text to both viewers. Users choose which sources to follow and can subscribe to several at once.

`chat-origin` accepts publisher connections and records the opening and retirement of each worker’s upstream attempt. `chat-node` embeds the installed Patchbay library and drives source placement, viewer admission, local delivery and peer relay. `chat` is an interactive line-oriented terminal client. The example uses a public text catalog and a trusted demo network for application commands. The Patchbay connections between workers use mutual TLS. Text messages are live and ephemeral. Each worker offers 64 viewer slots, each viewer can follow up to 16 sources, and a message can contain up to 1,000 bytes of text.

## Build

Build and install Patchbay with its cluster component. Configure the chat separately against the install prefix. The example requires Linux, CMake, C++20 and the same dependency toolchain as the installed library.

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
```

The script runs the terminal client on one worker and the distributed scenario in both startup modes. It checks that Alice’s publishing and viewing can land on different workers, that two viewers share a relay, and that revoking Bob’s subscription leaves Carol’s delivery intact. It removes the viewer worker from the application network and checks that the terminal reconnects through a different worker, restores its subscriptions and continues receiving the original upstream. Finally it isolates Alice’s source owner from the authority while keeping its origin connection intact. The origin log shows the old attempt close before the new owner opens a distinct stream instance. CTest also checks that a stalled reader overruns its bounded queue while a fast reader continues.

## Two Linux Hosts Over a VPN

On the two hosts, make `alpha-raft` and `beta-raft` resolve to the respective VPN addresses. The demo certificates use those exact DNS names as their sole DNS subject alternative names. Keep `root.crt` and the worker’s own `.crt` and `.key` in its certificate directory. The configuration must list the same members in the same order on both hosts. Use separate terminals for the origin and worker processes, and restrict access to their listening ports to the VPN. Replace the two chat IPs below with the host VPN addresses and run the matching worker on each host.

```sh
# host A
build/chat/chat-origin 0.0.0.0:9100
build/chat/chat-node peer alpha first ./alpha-state ./certs 10.0.0.1:9100 \
  alpha,10.0.0.1:9110,alpha-raft:9120 beta,10.0.0.2:9110,beta-raft:9120

# host B
build/chat/chat-node peer beta first ./beta-state ./certs 10.0.0.1:9100 \
  alpha,10.0.0.1:9110,alpha-raft:9120 beta,10.0.0.2:9110,beta-raft:9120

# from either host
build/chat/chat 10.0.0.1:9100 10.0.0.1:9110,10.0.0.2:9110 Alice alpha beta
build/chat/chat 10.0.0.1:9100 10.0.0.1:9110,10.0.0.2:9110 Bob beta alpha
```

For an outage exercise, the scripted scenario uses three voters so that the surviving two still have quorum.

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
