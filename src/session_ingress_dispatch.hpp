/*
 * pass an ingress route to the host operation that delivers the client
 * connection to its destination. verify the connection's session and
 * generation and the authenticated destination's node and incarnation.
 * send the reservation unchanged and require confirmation for the same
 * key. reconcile the original booking when a bind cannot be confirmed.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_INGRESS_DISPATCH_HPP
#define PATCHBAY_SESSION_INGRESS_DISPATCH_HPP

#include <cstdint>
#include <functional>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/subscription.hpp>

#include "session_ingress.hpp"
#include "session_reservation.hpp"

namespace patchbay {

/* return the key only to confirm a bind of this connection. */
using SessionIngressBind = std::function<std::optional<SessionReservationKey>(
    const SessionReservationKey&)>;

struct SessionIngressEndpoint {
    NodeId             node_id;
    NodeIncarnation    incarnation;
    SessionIngressBind bind_connection;
};

enum class SessionIngressDispatchResult : std::uint8_t {
    RECONCILE,
    BOUND,
    WRONG_CONNECTION,
    WRONG_DESTINATION,
    UNAVAILABLE,
};

/*
 * pass the current ingress route, the authenticated client's connection
 * identity, and a host operation for that connection at the verified peer.
 * run without holding authority or admission locks across the host call.
 */
[[nodiscard]] inline SessionIngressDispatchResult dispatch_session_ingress(
    const SessionIngressRoute& route, const SessionId& session_id,
    SessionGeneration generation, const SessionIngressEndpoint& endpoint) {
    const auto& key = route.reservation;
    if (key.session_id != session_id || key.session_generation != generation) {
        return SessionIngressDispatchResult::WRONG_CONNECTION;
    }
    if (key.serving_node_id != endpoint.node_id ||
        key.serving_incarnation != endpoint.incarnation) {
        return SessionIngressDispatchResult::WRONG_DESTINATION;
    }
    if (!endpoint.bind_connection) {
        return SessionIngressDispatchResult::UNAVAILABLE;
    }

    try {
        const auto REPLY = endpoint.bind_connection(key);
        return REPLY.has_value( ) && *REPLY == key
                   ? SessionIngressDispatchResult::BOUND
                   : SessionIngressDispatchResult::RECONCILE;
    } catch (...) {
        // the destination may have bound the connection before the error.
        return SessionIngressDispatchResult::RECONCILE;
    }
}

}  // namespace patchbay

#endif
