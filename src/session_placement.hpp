/*
 * propose a destination for an incoming client from eligible nodes and their
 * reported loads. discard any node whose active and pending counts would
 * overflow or whose total has reached its limit. rank the rest by load,
 * stream reuse, and node id. the chosen destination checks its current
 * capacity when asked to reserve the slot.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_PLACEMENT_HPP
#define PATCHBAY_SESSION_PLACEMENT_HPP

#include <cstddef>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <span>
#include <vector>

#include "count_placement.hpp"
#include "session_load.hpp"

namespace patchbay {

struct SessionPlacementCandidate {
    NodeId      node_id;
    SessionLoad load;
    std::size_t session_limit       = 0;
    bool        has_reusable_stream = false;
};

/*
 * pass only nodes eligible to serve this client. the destination confirms
 * that it still has room when it reserves the slot.
 */
[[nodiscard]] inline std::optional<NodeId> choose_session_destination(
    std::span<const SessionPlacementCandidate> candidates) {
    std::vector<CountPlacementCandidate> nodes_with_room;
    nodes_with_room.reserve(candidates.size( ));

    for (const auto& candidate : candidates) {
        const auto USED_SLOTS = candidate.load.total( );
        if (!USED_SLOTS.has_value( ) ||
            *USED_SLOTS >= candidate.session_limit) {
            continue;
        }
        nodes_with_room.push_back({
            .node_id        = candidate.node_id,
            .count          = *USED_SLOTS,
            .has_local_feed = candidate.has_reusable_stream,
        });
    }
    return choose_least_loaded_node(nodes_with_room);
}

}  // namespace patchbay

#endif
