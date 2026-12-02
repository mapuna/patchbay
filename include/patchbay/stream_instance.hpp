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
