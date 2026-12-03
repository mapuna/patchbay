/*
 * determine whether an upstream observation can supply the current ready
 * stream. compare the observation's entire attempt with the authorized one,
 * then extract the stream only if the matching observation says it is ready.
 * this keeps a late reply from making an obsolete stream available.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SOURCE_READINESS_HPP
#define PATCHBAY_SOURCE_READINESS_HPP

#include <optional>
#include <patchbay/stream_instance.hpp>
#include <patchbay/upstream_attempt.hpp>
#include <patchbay/upstream_observation.hpp>

namespace patchbay {

/* pass the currently authorized attempt from the committed source record. */
[[nodiscard]] inline std::optional<StreamInstance> resolve_ready_stream(
    const std::optional<UpstreamAttempt>& current_attempt,
    const UpstreamObservation&            observation) {
    if (!current_attempt.has_value( ) ||
        *current_attempt != observation.attempt) {
        return std::nullopt;
    }
    return observation.ready_stream( );
}

}  // namespace patchbay

#endif
