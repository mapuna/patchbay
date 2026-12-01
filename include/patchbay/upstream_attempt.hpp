#ifndef PATCHBAY_UPSTREAM_ATTEMPT_HPP
#define PATCHBAY_UPSTREAM_ATTEMPT_HPP

#include <patchbay/source_assignment.hpp>
#include <string>

namespace patchbay {

// The authority allocates this ID before dispatching an upstream open.
// Retries of the same open carry the original ID.
struct UpstreamAttemptId {
    std::string value;

    bool operator==(const UpstreamAttemptId& other) const = default;
};

// Keep the original assignment with the attempt so the authority can
// reconcile its outcome after a change of owner.
struct UpstreamAttempt {
    SourceAssignment  assignment;
    UpstreamAttemptId attempt_id;

    bool operator==(const UpstreamAttempt& other) const = default;
};

}  // namespace patchbay

#endif
