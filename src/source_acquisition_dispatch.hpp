/*
 * hand an upstream open to the host adapter after checking that the request
 * matches the current authorized attempt and names the local owner process.
 * a failed check returns an empty result before the call. after dispatch,
 * an exception or unusable reply leaves the outcome unknown, so preserve
 * the original attempt for reconciliation.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SOURCE_ACQUISITION_DISPATCH_HPP
#define PATCHBAY_SOURCE_ACQUISITION_DISPATCH_HPP

#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_acquisition.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/upstream_attempt.hpp>
#include <patchbay/upstream_observation.hpp>

namespace patchbay {

using SourceAdapterOperation =
    UpstreamObservation (SourceAcquisitionAdapter::*)(const UpstreamAttempt&);

/* preserve the attempt before the adapter can perform a physical effect. */
[[nodiscard]] inline UpstreamObservation observe_upstream(
    SourceAcquisitionAdapter& adapter, SourceAdapterOperation operation,
    const UpstreamAttempt& attempt) {
    UpstreamObservation unknown{
        .attempt = attempt,
        .outcome = UpstreamOutcomeUnknown{ },
    };
    try {
        auto observation = (adapter.*operation)(attempt);
        if (observation.attempt != attempt ||
            observation.outcome.valueless_by_exception( )) {
            return unknown;
        }
        return observation;
    } catch (...) {
        // the adapter may have acted before reporting the result
        return unknown;
    }
}

/*
 * read the authorized attempt from the authority before dispatching. an
 * empty result means the request was rejected before calling the adapter.
 */
[[nodiscard]] inline std::optional<UpstreamObservation> dispatch_acquire(
    SourceAcquisitionAdapter& adapter, const NodeId& local_node_id,
    const NodeIncarnation&                local_incarnation,
    const std::optional<UpstreamAttempt>& authorized_attempt,
    const UpstreamAttempt&                requested_attempt) {
    if (!authorized_attempt.has_value( ) ||
        *authorized_attempt != requested_attempt) {
        return std::nullopt;
    }

    const auto& assignment = authorized_attempt->assignment;
    if (assignment.owner_id != local_node_id ||
        assignment.owner_incarnation != local_incarnation) {
        return std::nullopt;
    }

    return observe_upstream(adapter, &SourceAcquisitionAdapter::acquire,
                            requested_attempt);
}

}  // namespace patchbay

#endif
