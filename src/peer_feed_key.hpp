#ifndef PATCHBAY_PEER_FEED_KEY_HPP
#define PATCHBAY_PEER_FEED_KEY_HPP

#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/stream_instance.hpp>
#include <patchbay/subscription.hpp>

#include "source_route.hpp"

namespace patchbay {

struct PeerFeedKey {
    StreamInstance    stream;
    RepresentationKey representation_key;
    NodeId            serving_node_id;
    NodeIncarnation   serving_incarnation;

    bool operator==(const PeerFeedKey& other) const = default;
};

/*
 * use a current route and a subscription already authorized by the host.
 * clients on the same serving process can use one feed when their keys match.
 */
[[nodiscard]] inline std::optional<PeerFeedKey> make_peer_feed_key(
    const SourceRoute& route, const Subscription& subscription,
    const NodeId& serving_node_id, const NodeIncarnation& serving_incarnation) {
    const auto& assignment = route.stream.assignment;
    if (route.kind != SourceRouteKind::REMOTE ||
        assignment.owner_id == serving_node_id) {
        return std::nullopt;
    }
    if (assignment.source_id != subscription.source_id) {
        return std::nullopt;
    }

    return PeerFeedKey{
        .stream              = route.stream,
        .representation_key  = subscription.representation_key,
        .serving_node_id     = serving_node_id,
        .serving_incarnation = serving_incarnation,
    };
}

}  // namespace patchbay

#endif
