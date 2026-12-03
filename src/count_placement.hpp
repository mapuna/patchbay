/*
 * choose an eligible node from load counts supplied by the caller. the
 * lowest count wins. at equal counts, prefer a node that can reuse a stream
 * it already receives, then use node id to break any remaining tie. an
 * empty candidate list produces no choice.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_COUNT_PLACEMENT_HPP
#define PATCHBAY_COUNT_PLACEMENT_HPP

#include <algorithm>
#include <cstddef>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <span>
#include <tuple>

namespace patchbay {

struct CountPlacementCandidate {
    NodeId      node_id;
    std::size_t count          = 0;
    bool        has_local_feed = false;
};

/*
 * pass assigned source counts for source placement or active session counts
 * plus pending admissions for client placement, using only eligible nodes.
 */
[[nodiscard]] inline std::optional<NodeId> choose_least_loaded_node(
    std::span<const CountPlacementCandidate> eligible_nodes) {
    const auto BEST_CANDIDATE = std::ranges::min_element(
        eligible_nodes, { }, [](const CountPlacementCandidate& candidate) {
            return std::tuple<std::size_t, bool, const NodeId&>{
                candidate.count, !candidate.has_local_feed, candidate.node_id};
        });
    if (BEST_CANDIDATE == eligible_nodes.end( )) {
        return std::nullopt;
    }
    return BEST_CANDIDATE->node_id;
}

}  // namespace patchbay

#endif
