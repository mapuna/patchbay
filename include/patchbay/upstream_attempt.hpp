/*
 * identify an authorized attempt to open an upstream connection. the authority
 * allocates the attempt id before dispatch, and each retry carries the same id
 * and original assignment. equality checks both fields so a reply can be
 * matched to its attempt even after the owner changes.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_UPSTREAM_ATTEMPT_HPP
#define PATCHBAY_UPSTREAM_ATTEMPT_HPP

#include <patchbay/source_assignment.hpp>
#include <string>

namespace patchbay {

/*
 * the authority allocates this id before dispatching an upstream open.
 * retries of the same open carry the original id.
 */
struct UpstreamAttemptId {
    std::string value;

    bool operator==(const UpstreamAttemptId& other) const = default;
};

/*
 * keep the original assignment with the attempt so the authority can
 * reconcile its outcome after a change of owner.
 */
struct UpstreamAttempt {
    SourceAssignment  assignment;
    UpstreamAttemptId attempt_id;

    bool operator==(const UpstreamAttempt& other) const = default;
};

}  // namespace patchbay

#endif
