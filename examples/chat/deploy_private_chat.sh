#!/usr/bin/env bash
# select the private chat compose topology from deployment configuration.
# pass all compose commands and options through to the chosen topology.
#
# Author: Anupam Gupta <mapuna@gmail.com>
# Copyright: Anupam Gupta <mapuna@gmail.com>

set -eu
chat_directory="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
case "${CHAT_PRIVACY_MODE:-split-proxy}" in
  split-proxy)
    files=(-f "$chat_directory/compose.yaml")
    if [[ "${CHAT_PRIVACY_IPV4:-true}" == false ]]; then
      files+=(-f "$chat_directory/compose.ipv6.yaml")
    fi
    export CHAT_IPV6="${CHAT_PRIVACY_IPV6:-${CHAT_IPV6:-false}}"
    files+=(-f "$chat_directory/compose.privacy.yaml")
    ;;
  peer-hopping)
    files=(-f "$chat_directory/compose.peer-hopping.yaml")
    ;;
  mixnet)
    files=(-f "$chat_directory/compose.yaml")
    if [[ "${CHAT_PRIVACY_IPV4:-true}" == false ]]; then
      files+=(-f "$chat_directory/compose.ipv6.yaml")
    fi
    export CHAT_IPV6="${CHAT_PRIVACY_IPV6:-${CHAT_IPV6:-false}}"
    files+=(-f "$chat_directory/compose.mixnet.yaml")
    ;;
  *)
    printf '%s\n' 'CHAT_PRIVACY_MODE must be split-proxy, peer-hopping, or mixnet' >&2
    exit 2
    ;;
esac
exec docker compose "${files[@]}" "$@"
