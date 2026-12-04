/*
 * identify a client's request for one representation of a source. the session
 * id and generation name the exact admitted run, so a replacement can carry its
 * own subscriptions. the host gives outputs the same representation key only
 * when clients may share them. subscriptions compare and order by all fields.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SUBSCRIPTION_HPP
#define PATCHBAY_SUBSCRIPTION_HPP

#include <compare>
#include <cstdint>
#include <patchbay/identifiers.hpp>
#include <string>

namespace patchbay {

/*
 * a replacement run of the same host session gets a new generation.
 * repeating admission for the same run keeps its generation.
 */
struct SessionGeneration {
    std::uint64_t value = 0;

    auto operator<=>(const SessionGeneration& other) const = default;
};

/*
 * for a given source, use the same key only for outputs the host allows
 * clients to share.
 */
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
