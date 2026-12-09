#!/usr/bin/env bash
# run one private publisher origin, one patchbay worker, and one attachment
# service together. the public entry runs on a separate network.
#
# Author: Anupam Gupta <mapuna@gmail.com>
# Copyright: Anupam Gupta <mapuna@gmail.com>

set -eu
node="$1"
members=(
  alpha,alpha-app:9110,alpha-raft:9120
  beta,beta-app:9110,beta-raft:9120
  gamma,gamma-app:9110,gamma-raft:9120
  delta,delta-app:9110,delta-raft:9120
)
children=()
cleanup() {
  if ((${#children[@]})); then
    kill "${children[@]}" 2>/dev/null || true
    wait "${children[@]}" 2>/dev/null || true
  fi
}
trap cleanup EXIT
trap 'exit 0' TERM INT
/demo/chat-origin "$node-app:9100" &
children+=("$!")
/demo/chat-node "${CHAT_MODE:-peer}" "$node" initial /state /worker "$node-app:9100" "${members[@]}" &
children+=("$!")
/demo/chat-gateway --peer "$node-attach:9444" "$node-app:9100" \
  alpha-app:9110,beta-app:9110,gamma-app:9110,delta-app:9110 \
  /peer/peer.crt /peer/peer.key /grants.book "$node" &
children+=("$!")
wait -n "${children[@]}"
