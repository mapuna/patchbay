/*
 * record what the host adapter observed for a specific upstream attempt.
 * the outcome can be unknown, in progress, ready with a stream id, or inactive
 * with an evidence reference. extracting a ready stream pairs that id with
 * the attempt's original assignment. the caller checks that the attempt is
 * current before publishing the stream.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_UPSTREAM_OBSERVATION_HPP
#define PATCHBAY_UPSTREAM_OBSERVATION_HPP

#include <cstdint>
#include <optional>
#include <patchbay/stream_instance.hpp>
#include <patchbay/upstream_attempt.hpp>
#include <string>
#include <variant>

namespace patchbay {

struct UpstreamOutcomeUnknown {};
struct UpstreamInProgress {};

struct UpstreamReady {
    StreamInstanceId stream_instance_id;
};

struct UpstreamInactive {
    // use a nonsecret reference to evidence that the session ended or the
    // attempt failed before opening one.
    std::string evidence_reference;
};

using UpstreamOutcome = std::variant<UpstreamOutcomeUnknown, UpstreamInProgress,
                                     UpstreamReady, UpstreamInactive>;

/*
 * the authority checks that this attempt is still current before publishing
 * a ready stream.
 */
struct UpstreamObservation {
    UpstreamAttempt attempt;
    UpstreamOutcome outcome;
    // set by the core when dispatching. the host adapter leaves it empty.
    std::optional<std::uint64_t> source_revision = std::nullopt;

    [[nodiscard]] std::optional<StreamInstance> ready_stream( ) const {
        if (const auto* ready = std::get_if<UpstreamReady>(&outcome);
            ready != nullptr) {
            return StreamInstance{
                .assignment         = attempt.assignment,
                .stream_instance_id = ready->stream_instance_id};
        }
        return std::nullopt;
    }
};

}  // namespace patchbay

#endif
