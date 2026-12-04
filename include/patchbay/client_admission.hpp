/*
 * define the host-facing contract for reserving and binding client sessions.
 * a request id identifies a logical admission across retries. a ticket
 * carries the exact reservation to its destination process. each placeable
 * host session has a binding handle for its admission slot. the host owns
 * the work bound to the slot, including any connection or recording job.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_CLIENT_ADMISSION_HPP
#define PATCHBAY_CLIENT_ADMISSION_HPP

#include <cstdint>
#include <memory>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/subscription.hpp>
#include <string>
#include <variant>
#include <vector>

namespace patchbay {

struct ClientSessionIdentity {
    SessionId         session_id;
    SessionGeneration generation;

    bool operator==(const ClientSessionIdentity& other) const = default;
};

struct SessionAdmissionRequest {
    std::string           request_id;
    ClientSessionIdentity connection;
    /* omit the list to consider every member that accepts sessions. */
    std::optional<std::vector<NodeId>> eligible_nodes = std::nullopt;

    bool operator==(const SessionAdmissionRequest& other) const = default;
};

/* pass the complete ticket to the selected process at bind. its scope is
 * one cluster and it confers no right to receive a source. */
struct SessionAdmissionTicket {
    ClientSessionIdentity connection;
    NodeId                serving_node_id;
    NodeIncarnation       serving_incarnation;
    std::string           reservation_id;
    std::string           cluster_id;

    bool operator==(const SessionAdmissionTicket& other) const = default;
};

/* a past bind for this ticket may be reported after the session closes. */
struct SessionAdmissionAlreadyBound {
    SessionAdmissionTicket ticket;
};

/* use outcome unknown when a request may have taken effect before a failure. */
enum class SessionReserveFailure : std::uint8_t {
    OUTCOME_UNKNOWN,
    AUTHORITY_UNAVAILABLE,
    NO_CAPACITY,
    INVALID_REQUEST,
    UNAUTHORIZED,
};

using SessionReserveResult =
    std::variant<SessionReserveFailure, SessionAdmissionTicket,
                 SessionAdmissionAlreadyBound>;

enum class SessionBindResult : std::uint8_t {
    OUTCOME_UNKNOWN,
    BOUND,
    REJECTED,
};

enum class SessionCancelResult : std::uint8_t {
    OUTCOME_UNKNOWN,
    CANCELLED,
    ALREADY_BOUND,
    EXPIRED,
    REJECTED,
};

/* own one admission slot for an authorized host session at the destination. */
class ClientSessionBinding {
public:
    virtual ~ClientSessionBinding( ) = default;

    ClientSessionBinding(const ClientSessionBinding&)            = delete;
    ClientSessionBinding& operator=(const ClientSessionBinding&) = delete;
    ClientSessionBinding(ClientSessionBinding&&)                 = delete;
    ClientSessionBinding& operator=(ClientSessionBinding&&)      = delete;

    /*
     * confirm a bind only for this host session. apply the destination's
     * expiry check when consuming the ticket. a repeated bind of the same
     * ticket can recover its acknowledgement while the binding is open.
     * a rejection applies to this binding. reconcile the original request
     * for the disposition of the reservation.
     */
    [[nodiscard]] virtual SessionBindResult bind_session(
        const SessionAdmissionTicket& ticket) = 0;

    /* release this bound slot once, including on destruction. the host stops
     * its own work. use cancel_session to release a ticket before bind. */
    virtual void close_session( ) = 0;

protected:
    ClientSessionBinding( ) = default;
};

/* the host authorizes its session and arranges execution at the destination. */
class ClientSessionAdmission {
public:
    virtual ~ClientSessionAdmission( ) = default;

    ClientSessionAdmission(const ClientSessionAdmission&)            = delete;
    ClientSessionAdmission& operator=(const ClientSessionAdmission&) = delete;
    ClientSessionAdmission(ClientSessionAdmission&&)                 = delete;
    ClientSessionAdmission& operator=(ClientSessionAdmission&&)      = delete;

    /*
     * supply an authorized host session identity. return a ticket only after
     * the destination acknowledges the reservation and the authority records
     * it. after an uncertain reserve or bind, repeat the original request to
     * reconcile it. changed arguments under the same request id are invalid.
     */
    [[nodiscard]] virtual SessionReserveResult reserve_session(
        const SessionAdmissionRequest& request) = 0;

    /*
     * cancel only this pending ticket. repeat the same ticket to recover an
     * uncertain result. an already-bound result leaves the live binding alone.
     */
    [[nodiscard]] virtual SessionCancelResult cancel_session(
        const SessionAdmissionTicket& ticket) = 0;

    /*
     * prepare one handle for an authorized host session at this destination.
     * the identity can designate a connection, an outbound sink, or a job.
     * an empty handle means the service could not prepare it. let the service
     * outlive the handles it creates.
     */
    [[nodiscard]] virtual std::unique_ptr<ClientSessionBinding>
    prepare_connection(const ClientSessionIdentity& connection) = 0;

protected:
    ClientSessionAdmission( ) = default;
};

}  // namespace patchbay

#endif
