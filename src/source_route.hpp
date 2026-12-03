/*
 * find a route from a serving process to a client's authorized source.
 * resolve the current ready stream from the attempt and observation, then
 * return a remote route for another owner node or a local route for this
 * process. return an empty route if the current stream is unavailable or
 * the assignment names a different incarnation of this node.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SOURCE_ROUTE_HPP
#define PATCHBAY_SOURCE_ROUTE_HPP

#include <cstdint>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/stream_instance.hpp>
#include <patchbay/upstream_attempt.hpp>
#include <patchbay/upstream_observation.hpp>
#include <utility>

#include "source_readiness.hpp"

namespace patchbay {

enum class SourceRouteKind : std::uint8_t { LOCAL, REMOTE };

struct SourceRoute {
    SourceRouteKind kind;
    StreamInstance  stream;
};

/*
 * the caller supplies the current attempt and the observation for a source
 * the client is authorized to receive. an empty route means unavailable.
 */
[[nodiscard]] inline std::optional<SourceRoute> resolve_source_route(
    const NodeId& serving_node_id, const NodeIncarnation& serving_incarnation,
    const std::optional<UpstreamAttempt>&     current_attempt,
    const std::optional<UpstreamObservation>& observation) {
    if (!observation.has_value( )) {
        return std::nullopt;
    }

    auto stream = resolve_ready_stream(current_attempt, *observation);
    if (!stream.has_value( )) {
        return std::nullopt;
    }

    const auto& assignment = stream->assignment;
    if (assignment.owner_id != serving_node_id) {
        return SourceRoute{.kind   = SourceRouteKind::REMOTE,
                           .stream = std::move(*stream)};
    }
    if (assignment.owner_incarnation != serving_incarnation) {
        return std::nullopt;
    }
    return SourceRoute{.kind   = SourceRouteKind::LOCAL,
                       .stream = std::move(*stream)};
}

}  // namespace patchbay

#endif
