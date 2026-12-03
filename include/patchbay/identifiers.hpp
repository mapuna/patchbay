/*
 * identify logical sources, nodes, and client sessions across connections.
 * each type wraps a string so callers can compare and order ids of the same
 * kind without mixing them. the host maps aliases for one source to the same
 * id, a node keeps its id across restarts, and a client can hold several
 * sessions with distinct ids.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_IDENTIFIERS_HPP
#define PATCHBAY_IDENTIFIERS_HPP

#include <compare>
#include <string>

namespace patchbay {

/* the host resolves all references to the same logical source to this id. */
struct SourceId {
    std::string value;

    auto operator<=>(const SourceId& other) const = default;
};

/* a node keeps this id when its process restarts. */
struct NodeId {
    std::string value;

    auto operator<=>(const NodeId& other) const = default;
};

/* one client can have several sessions, each with its own id. */
struct SessionId {
    std::string value;

    auto operator<=>(const SessionId& other) const = default;
};

}  // namespace patchbay

#endif
