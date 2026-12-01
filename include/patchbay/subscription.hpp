#ifndef PATCHBAY_SUBSCRIPTION_HPP
#define PATCHBAY_SUBSCRIPTION_HPP

#include <compare>
#include <cstdint>
#include <patchbay/identifiers.hpp>
#include <string>

namespace patchbay {

// A new connection for the same session gets a new generation. Repeating
// admission for the same connection keeps its generation.
struct SessionGeneration {
    std::uint64_t value = 0;

    auto operator<=>(const SessionGeneration& other) const = default;
};

// For a given source, use the same key only for outputs the host allows
// clients to share.
struct RepresentationKey {
    std::string value;

    auto operator<=>(const RepresentationKey& other) const = default;
};

struct Subscription {
    SessionId         session_id;
    SessionGeneration session_generation;
    SourceId          source_id;
    RepresentationKey representation_key;

    auto operator<=>(const Subscription& other) const = default;
};

}  // namespace patchbay

#endif
