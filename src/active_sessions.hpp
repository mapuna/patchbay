/*
 * count accepted client connections on one destination process. to bind,
 * verify the destination and insert the session id and generation before
 * consuming its reservation. remove the new entry if the reservation rejects
 * the bind. closing removes only the specified generation, so a delayed
 * disconnect leaves a replacement connection in the count.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_ACTIVE_SESSIONS_HPP
#define PATCHBAY_ACTIVE_SESSIONS_HPP

#include <cstddef>
#include <functional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/subscription.hpp>
#include <set>
#include <tuple>
#include <utility>

#include "session_reservation.hpp"

namespace patchbay {

/* the destination serializes changes to this table and its reservations. */
class ActiveSessions {
public:
    ActiveSessions(NodeId serving_node_id, NodeIncarnation serving_incarnation)
        : node_id(std::move(serving_node_id)),
          incarnation(std::move(serving_incarnation)) {}

    ActiveSessions(const ActiveSessions&)            = delete;
    ActiveSessions& operator=(const ActiveSessions&) = delete;
    ActiveSessions(ActiveSessions&&)                 = delete;
    ActiveSessions& operator=(ActiveSessions&&)      = delete;
    ~ActiveSessions( )                               = default;

    [[nodiscard]] bool try_bind(SessionReservation&          reservation,
                                const SessionReservationKey& key,
                                SessionReservation::Clock::time_point now) {
        if (key.serving_node_id != node_id ||
            key.serving_incarnation != incarnation) {
            return false;
        }

        // allocate the table entry before consuming the reservation.
        const auto [position, inserted] =
            connections.emplace(key.session_id, key.session_generation);
        if (!inserted) {
            return false;
        }
        if (reservation.try_bind(key, now)) {
            return true;
        }

        connections.erase(position);
        return false;
    }

    /* a disconnect releases the entry for that connection's generation. */
    [[nodiscard]] bool close(const SessionId&  session_id,
                             SessionGeneration generation) {
        const auto POSITION =
            connections.find(std::tie(session_id, generation));
        if (POSITION == connections.end( )) {
            return false;
        }
        connections.erase(POSITION);
        return true;
    }

    [[nodiscard]] std::size_t size( ) const { return connections.size( ); }

    [[nodiscard]] bool contains(const SessionId&  session_id,
                                SessionGeneration generation) const {
        return connections.contains(std::tie(session_id, generation));
    }

private:
    using ConnectionKey = std::tuple<SessionId, SessionGeneration>;

    NodeId                               node_id;
    NodeIncarnation                      incarnation;
    std::set<ConnectionKey, std::less<>> connections;
};

}  // namespace patchbay

#endif
