/*
 * identify the stream produced by one successful upstream open. keep the
 * original source assignment alongside a fresh stream id so a reconnect
 * under the same assignment still produces a distinct stream. equality checks
 * both the assignment and the stream id.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_STREAM_INSTANCE_HPP
#define PATCHBAY_STREAM_INSTANCE_HPP

#include <patchbay/source_assignment.hpp>
#include <string>

namespace patchbay {

/*
 * each successful upstream open gets a fresh id, including a reconnect by
 * the same owner under the same ownership generation.
 */
struct StreamInstanceId {
    std::string value;

    bool operator==(const StreamInstanceId& other) const = default;
};

/* keep the assignment that was in effect when this stream opened. */
struct StreamInstance {
    SourceAssignment assignment;
    StreamInstanceId stream_instance_id;

    bool operator==(const StreamInstance& other) const = default;
};

}  // namespace patchbay

#endif
