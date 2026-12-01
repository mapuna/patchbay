#ifndef PATCHBAY_SOURCE_ASSIGNMENT_HPP
#define PATCHBAY_SOURCE_ASSIGNMENT_HPP

#include <compare>
#include <cstdint>
#include <patchbay/identifiers.hpp>
#include <string>

namespace patchbay {

// Each process start gets a new incarnation under the same node ID.
struct NodeIncarnation {
    std::string value;

    bool operator==(const NodeIncarnation& other) const = default;
};

// The authority orders ownership changes for a source by generation.
struct OwnershipGeneration {
    std::uint64_t value = 0;

    auto operator<=>(const OwnershipGeneration& other) const = default;
};

// An assignment records the intended owner. A grant authorizes the upstream
// open, and the acquisition adapter reports when the stream is ready.
struct SourceAssignment {
    SourceId            source_id;
    NodeId              owner_id;
    NodeIncarnation     owner_incarnation;
    OwnershipGeneration generation;

    bool operator==(const SourceAssignment& other) const = default;
};

}  // namespace patchbay

#endif
