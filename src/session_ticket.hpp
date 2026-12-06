/*
 * convert between the admission ticket presented by a host and the exact
 * reservation key used by a destination. carry the cluster identity on the
 * host ticket and preserve every field of the original booking key.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_TICKET_HPP
#define PATCHBAY_SESSION_TICKET_HPP

#include <patchbay/client_admission.hpp>
#include <string>

#include "session_reservation.hpp"

namespace patchbay {

[[nodiscard]] inline SessionAdmissionTicket admission_ticket(
    const SessionReservationKey& key, const std::string& cluster_id) {
    return {
        .connection          = {.session_id = key.session_id,
                                .generation = key.session_generation},
        .serving_node_id     = key.serving_node_id,
        .serving_incarnation = key.serving_incarnation,
        .reservation_id      = key.reservation_id.value,
        .cluster_id          = cluster_id,
    };
}

[[nodiscard]] inline SessionReservationKey reservation_key(
    const SessionAdmissionTicket& ticket) {
    return {
        .session_id          = ticket.connection.session_id,
        .session_generation  = ticket.connection.generation,
        .serving_node_id     = ticket.serving_node_id,
        .serving_incarnation = ticket.serving_incarnation,
        .reservation_id      = {.value = ticket.reservation_id},
    };
}

}  // namespace patchbay

#endif
