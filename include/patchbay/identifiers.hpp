#ifndef PATCHBAY_IDENTIFIERS_HPP
#define PATCHBAY_IDENTIFIERS_HPP

#include <compare>
#include <string>

namespace patchbay {

// The host resolves all references to the same logical source to this ID.
struct SourceId {
    std::string value;

    auto operator<=>(const SourceId& other) const = default;
};

// A node keeps this ID when its process restarts.
struct NodeId {
    std::string value;

    auto operator<=>(const NodeId& other) const = default;
};

// One client can have several sessions, each with its own ID.
struct SessionId {
    std::string value;

    auto operator<=>(const SessionId& other) const = default;
};

}  // namespace patchbay

#endif
