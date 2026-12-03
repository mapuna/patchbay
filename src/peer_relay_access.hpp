/*
 * decide whether the source owner may open a requested peer relay. check
 * that the request names the authenticated receiving node and incarnation,
 * that the stream is current, and that the receiver is another node. the
 * request must then match the owner's authorized relay key, including the
 * permitted representation.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_PEER_RELAY_ACCESS_HPP
#define PATCHBAY_PEER_RELAY_ACCESS_HPP

#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/stream_instance.hpp>

#include "peer_feed_key.hpp"

namespace patchbay {

/*
 * use the peer identity verified by authentication and membership. read the
 * current stream and authorized relay from the source owner's state.
 */
[[nodiscard]] inline bool may_open_peer_relay(
    const PeerFeedKey& request, const NodeId& authenticated_peer_id,
    const NodeIncarnation&               authenticated_peer_incarnation,
    const std::optional<StreamInstance>& current_stream,
    const std::optional<PeerFeedKey>&    authorized_relay) {
    if (request.serving_node_id != authenticated_peer_id ||
        request.serving_incarnation != authenticated_peer_incarnation) {
        return false;
    }
    if (!current_stream.has_value( ) || request.stream != *current_stream) {
        return false;
    }
    if (request.serving_node_id == current_stream->assignment.owner_id) {
        return false;
    }
    return authorized_relay.has_value( ) && request == *authorized_relay;
}

}  // namespace patchbay

#endif
