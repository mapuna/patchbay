/*
 * propose a bounded batch of count-based source placements. handle sources
 * without an eligible owner first. reserve each proposed change in the
 * sampled counts and move a healthy source only when it reduces imbalance.
 * leave execution and source retirement to the caller.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_CLUSTER_SOURCE_PLACEMENT_HPP
#define PATCHBAY_TRANSPORT_CLUSTER_SOURCE_PLACEMENT_HPP

#include <algorithm>
#include <functional>
#include <map>
#include <patchbay/cluster.hpp>
#include <span>
#include <utility>
#include <vector>

#include "../count_placement.hpp"

namespace patchbay::transport {

struct ClusterSourceLoad {
    NodeIncarnation incarnation;
    std::size_t     count = 0;
};

using ClusterSourceLoads = std::map<NodeId, ClusterSourceLoad>;

[[nodiscard]] inline ClusterSourceLoads::iterator current_owner(
    ClusterSourceLoads& workers, const SourceSnapshot& source) {
    if (source.assignment) {
        const auto OWNER = workers.find(source.assignment->owner_id);
        if (OWNER != workers.end( ) &&
            OWNER->second.incarnation == source.assignment->owner_incarnation) {
            return OWNER;
        }
    }
    return workers.end( );
}

[[nodiscard]] inline std::vector<ClusterSourcePlacement>
propose_source_placements(std::span<const SourceDirectoryEntry> records,
                          ClusterSourceLoads                    workers,
                          const ClusterSourceEligibility&       eligible,
                          std::size_t                           limit) {
    if (limit == 0 || workers.empty( )) {
        return { };
    }
    struct Subject {
        const SourceDirectoryEntry*  entry;
        ClusterSourceLoads::iterator owner;
        std::vector<NodeId>          eligible;
        bool                         replace;
    };
    std::vector<Subject> sources;
    for (const auto& record : records) {
        const auto OWNER = current_owner(workers, record.source);
        if (OWNER != workers.end( )) {
            ++OWNER->second.count;
        }
        if (record.source.removed || record.source.removal_pending) {
            continue;
        }
        auto options = eligible(record.id);
        if (!options.empty( )) {
            const bool REPLACE =
                OWNER == workers.end( ) ||
                std::ranges::find(options, OWNER->first) == options.end( );
            sources.push_back({.entry    = &record,
                               .owner    = OWNER,
                               .eligible = std::move(options),
                               .replace  = REPLACE});
        }
    }
    std::ranges::stable_sort(sources, std::greater{ }, &Subject::replace);

    std::vector<ClusterSourcePlacement> plan;
    for (const auto& source : sources) {
        std::vector<CountPlacementCandidate> candidates;
        for (const auto& id : source.eligible) {
            const auto TARGET = workers.find(id);
            if (TARGET != workers.end( )) {
                const bool CURRENT = TARGET == source.owner;
                candidates.push_back(
                    {.node_id = id,
                     .count   = TARGET->second.count -
                              static_cast<std::size_t>(CURRENT),
                     .has_local_feed = CURRENT});
            }
        }
        const auto SELECTED = choose_least_loaded_node(candidates);
        if (!SELECTED) {
            continue;
        }
        const auto TARGET = workers.find(*SELECTED);
        if (TARGET == source.owner) {
            continue;
        }
        if (source.owner != workers.end( )) {
            // a tie after the move would only swap which node has more work
            if (!source.replace &&
                source.owner->second.count <= TARGET->second.count + 1) {
                continue;
            }
            --source.owner->second.count;
        }
        ++TARGET->second.count;
        plan.push_back({.id       = source.entry->id,
                        .revision = source.entry->source.revision,
                        .owner    = {.node        = TARGET->first,
                                     .incarnation = TARGET->second.incarnation}});
        if (plan.size( ) == limit) {
            break;
        }
    }
    return plan;
}

}  // namespace patchbay::transport

#endif
