/*
 * bind a reservation to one authenticated client connection at the receiving
 * process. match the presented key against the current authorized booking and
 * the connection's identity before consuming the slot. keep the result on
 * this receiver so the same connection can repeat its acknowledgement.
 * serialize bind with disconnect and release only a slot this receiver owns.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_INGRESS_RECEIVER_HPP
#define PATCHBAY_SESSION_INGRESS_RECEIVER_HPP

#include <mutex>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/subscription.hpp>
#include <type_traits>
#include <utility>

#include "session_admission.hpp"
#include "session_reservation.hpp"

namespace patchbay {

/*
 * create one receiver for each physical connection after the host authenticates
 * it and prepares it for admission. the destination admission table must
 * outlive the receiver. close the receiver when the host closes the socket.
 */
class SessionIngressReceiver {
public:
    SessionIngressReceiver(SessionAdmission& destination,
                           SessionId         connection_session_id,
                           SessionGeneration connection_generation)
        : admission(destination),
          session_id(std::move(connection_session_id)),
          generation(connection_generation) {}

    SessionIngressReceiver(const SessionIngressReceiver&)            = delete;
    SessionIngressReceiver& operator=(const SessionIngressReceiver&) = delete;
    SessionIngressReceiver(SessionIngressReceiver&&)                 = delete;
    SessionIngressReceiver& operator=(SessionIngressReceiver&&)      = delete;
    ~SessionIngressReceiver( ) { close( ); }

    /* pass the current booking read from the authority. */
    [[nodiscard]] std::optional<SessionReservationKey> try_bind(
        const SessionReservationKey&                presented_key,
        const std::optional<SessionReservationKey>& authorized_booking) {
        if (!authorized_booking.has_value( ) ||
            *authorized_booking != presented_key ||
            presented_key.session_id != session_id ||
            presented_key.session_generation != generation) {
            return std::nullopt;
        }

        const std::scoped_lock LOCK(mutex);
        if (closed) {
            return std::nullopt;
        }
        if (bound_reservation.has_value( )) {
            return *bound_reservation == presented_key ? bound_reservation
                                                       : std::nullopt;
        }

        // prepare the retained key before consuming the reservation.
        auto binding = presented_key;
        if (!admission.try_bind(presented_key)) {
            return std::nullopt;
        }
        static_assert(
            std::is_nothrow_move_constructible_v<SessionReservationKey>);
        bound_reservation.emplace(std::move(binding));
        return bound_reservation;
    }

    void close( ) {
        const std::scoped_lock LOCK(mutex);
        if (bound_reservation.has_value( )) {
            static_cast<void>(admission.close(session_id, generation));
            bound_reservation.reset( );
        }
        closed = true;
    }

private:
    SessionAdmission&                    admission;
    SessionId                            session_id;
    SessionGeneration                    generation;
    std::mutex                           mutex;
    std::optional<SessionReservationKey> bound_reservation;
    bool                                 closed = false;
};

}  // namespace patchbay

#endif
