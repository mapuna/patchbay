/*
 * verify public admission against delayed upstream evidence, removal during
 * acquisition, cross-cluster tickets, and races for admission capacity,
 * bind, and close. use host-owned stand-ins to check library state.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <array>
#include <barrier>
#include <cstdlib>
#include <future>
#include <iostream>
#include <optional>
#include <patchbay/core.hpp>
#include <source_location>
#include <string>
#include <utility>
#include <variant>

namespace {

using namespace patchbay;

const NodeId                NODE{"worker"};
const NodeIncarnation       INCARNATION{"worker-1"};
const SourceId              SOURCE{"camera"};
const SubscriptionTarget    TARGET{SOURCE, {"video"}};
const ClientSessionIdentity SESSION{{"host-job"}, {1}};

[[noreturn]] void fail(std::source_location location) {
    std::cerr << location.file_name( ) << ':' << location.line( )
              << ": admission check failed\n";
    std::abort( );
}

void check(bool                 ok,
           std::source_location location = std::source_location::current( )) {
    if (!ok) {
        fail(location);
    }
}

template <typename T>
T require_value(std::optional<T> value, std::source_location location =
                                            std::source_location::current( )) {
    if (!value.has_value( )) {
        fail(location);
    }
    return std::move(*value);
}

void join(InMemoryCore& core, std::string cluster_id) {
    check(core.join_node({.cluster_id    = std::move(cluster_id),
                          .node_id       = NODE,
                          .incarnation   = INCARNATION,
                          .session_limit = 1}) == CoreStatus::APPLIED);
}

class Adapter final : public SourceAcquisitionAdapter {
public:
    UpstreamObservation acquire(const UpstreamAttempt& attempt) override {
        if (checkpoint != nullptr) {
            checkpoint->arrive_and_wait( );
            checkpoint->arrive_and_wait( );
        }
        open = true;
        return {.attempt = attempt, .outcome = UpstreamReady{{"stream-1"}}};
    }

    UpstreamObservation retire(const UpstreamAttempt& attempt) override {
        if (retirement_unknown) {
            return {.attempt = attempt, .outcome = UpstreamOutcomeUnknown{}};
        }
        open = false;
        return {.attempt = attempt,
                .outcome = UpstreamInactive{"host-evidence"}};
    }

    UpstreamObservation inspect_attempt(
        const UpstreamAttempt& attempt) override {
        if (open) {
            return {.attempt = attempt, .outcome = UpstreamReady{{"stream-1"}}};
        }
        return {.attempt = attempt, .outcome = UpstreamInactive{"not-opened"}};
    }

    std::barrier<>* checkpoint         = nullptr;
    bool            open               = false;
    bool            retirement_unknown = false;
};

UpstreamAttempt authorize(InMemoryCore& core) {
    join(core, "source-tests");
    const auto REGISTERED = core.register_source(SOURCE, "catalog-key");
    check(REGISTERED.status == CoreStatus::APPLIED);
    const auto PLACED =
        core.place_source(SOURCE, REGISTERED.revision, std::array{NODE});
    check(PLACED.status == CoreStatus::APPLIED);
    return require_value(
        core.authorize_attempt(SOURCE, PLACED.revision, {"open-1"}).attempt);
}

void check_delayed_inspection( ) {
    InMemoryCore core({.cluster_id = "source-tests"});
    Adapter      adapter;
    const auto   ATTEMPT = authorize(core);
    const auto   OLD     = require_value(
        core.inspect_source_attempt(adapter, NODE, INCARNATION, ATTEMPT));
    const auto READY = require_value(
        core.dispatch_source_acquisition(adapter, NODE, INCARNATION, ATTEMPT));
    check(adapter.open);
    check(core.record_observation(OLD).status == CoreStatus::STALE_REVISION);
    check(core.record_observation(OLD, require_value(READY.source_revision))
              .status == CoreStatus::STALE_REVISION);
    check(core.authorize_attempt(SOURCE, require_value(READY.source_revision),
                                 {"open-2"})
              .update.status == CoreStatus::BUSY);
    const auto PUBLISHED = core.record_observation(READY);
    check(PUBLISHED.status == CoreStatus::APPLIED);
    check(core.resolve_route(NODE, INCARNATION, TARGET).kind ==
          SubscriptionRouteKind::LOCAL);

    const auto REMOVAL = core.remove_source(SOURCE, PUBLISHED.revision);
    check(REMOVAL.status == CoreStatus::APPLIED);
    check(require_value(core.read_source(SOURCE)).removal_pending);
    check(core.resolve_route(NODE, INCARNATION, TARGET).kind ==
          SubscriptionRouteKind::UNAVAILABLE);
}

void check_inflight_removal( ) {
    InMemoryCore core({.cluster_id = "source-tests"});
    std::barrier checkpoint(2);
    Adapter      adapter;
    adapter.checkpoint = &checkpoint;
    const auto ATTEMPT = authorize(core);
    auto       open    = std::async(std::launch::async, [&] {
        return core.dispatch_source_acquisition(adapter, NODE, INCARNATION,
                                                         ATTEMPT);
    });
    checkpoint.arrive_and_wait( );
    const auto REMOVAL = core.remove_source(
        SOURCE, require_value(core.read_source(SOURCE)).revision);
    check(REMOVAL.status == CoreStatus::APPLIED);
    check(core.remove_source(SOURCE, REMOVAL.revision).status ==
          CoreStatus::UNCHANGED);
    check(!core.dispatch_source_retirement(adapter, NODE, INCARNATION, ATTEMPT)
               .has_value( ));
    checkpoint.arrive_and_wait( );
    check(core.record_observation(require_value(open.get( ))).status ==
          CoreStatus::STALE_REVISION);
    check(!core.dispatch_source_acquisition(adapter, NODE, INCARNATION, ATTEMPT)
               .has_value( ));
    adapter.retirement_unknown = true;
    const auto UNKNOWN         = require_value(
        core.dispatch_source_retirement(adapter, NODE, INCARNATION, ATTEMPT));
    check(core.record_observation(UNKNOWN).status == CoreStatus::APPLIED);
    check(require_value(core.read_source(SOURCE)).removal_pending);
    check(adapter.open);
    adapter.retirement_unknown = false;
    const auto RETIRED         = require_value(
        core.dispatch_source_retirement(adapter, NODE, INCARNATION, ATTEMPT));
    const auto REMOVED = core.record_observation(RETIRED);
    check(REMOVED.status == CoreStatus::APPLIED);
    check(require_value(core.read_source(SOURCE)).removed);
    check(require_value(core.read_node(NODE, INCARNATION)).assigned_sources ==
          0);
    check(!adapter.open);
    check(core.register_source(SOURCE, "new-catalog-key", REMOVED.revision)
              .status == CoreStatus::APPLIED);
}

SessionAdmissionTicket reserve(ClientSessionAdmission& service,
                               std::string             request_id) {
    return std::get<SessionAdmissionTicket>(service.reserve_session(
        {.request_id = std::move(request_id), .connection = SESSION}));
}

void check_ticket_scope_and_cancel( ) {
    InMemoryCore first({.cluster_id = "first"});
    InMemoryCore second({.cluster_id = "second"});
    join(first, "first");
    join(second, "second");
    auto       a       = first.client_admission(NODE, INCARNATION);
    auto       b       = second.client_admission(NODE, INCARNATION);
    const auto FOREIGN = reserve(*a, "first-slot");
    const auto LOCAL   = reserve(*b, "first-slot");
    auto       binding = b->prepare_connection(SESSION);
    check(FOREIGN != LOCAL);
    check(binding->bind_session(FOREIGN) == SessionBindResult::REJECTED);
    check(b->cancel_session(FOREIGN) == SessionCancelResult::REJECTED);
    check(b->cancel_session(LOCAL) == SessionCancelResult::CANCELLED);
    check(require_value(second.read_node(NODE, INCARNATION))
              .pending_reservations == 0);
    const auto RETRY = reserve(*b, "new-slot");
    check(RETRY != LOCAL);
    check(b->cancel_session(LOCAL) == SessionCancelResult::CANCELLED);
    check(binding->bind_session(LOCAL) == SessionBindResult::REJECTED);
    check(binding->bind_session(RETRY) == SessionBindResult::BOUND);
    check(b->cancel_session(RETRY) == SessionCancelResult::ALREADY_BOUND);
    check(require_value(second.read_node(NODE, INCARNATION)).active_sessions ==
          1);
}

void check_cancel_racing_bind( ) {
    InMemoryCore core({.cluster_id = "race"});
    join(core, "race");
    auto         service = core.client_admission(NODE, INCARNATION);
    auto         binding = service->prepare_connection(SESSION);
    const auto   TICKET  = reserve(*service, "race-slot");
    std::barrier start(2);
    auto         bind = std::async(std::launch::async, [&] {
        start.arrive_and_wait( );
        return binding->bind_session(TICKET);
    });
    start.arrive_and_wait( );
    const auto CANCELLED = service->cancel_session(TICKET);
    const auto BOUND     = bind.get( );
    check((CANCELLED == SessionCancelResult::CANCELLED &&
           BOUND == SessionBindResult::REJECTED) ||
          (CANCELLED == SessionCancelResult::ALREADY_BOUND &&
           BOUND == SessionBindResult::BOUND));
    binding.reset( );
    const auto LOAD = require_value(core.read_node(NODE, INCARNATION));
    check(LOAD.active_sessions == 0 && LOAD.pending_reservations == 0);
}

void check_reservations_racing_for_capacity( ) {
    constexpr std::size_t CLIENTS = 8;
    InMemoryCore          core({.cluster_id = "capacity"});
    join(core, "capacity");
    auto           service = core.client_admission(NODE, INCARNATION);
    std::barrier<> start(CLIENTS);
    std::array<std::future<SessionReserveResult>, CLIENTS> requests;
    for (std::size_t client = 0; client < requests.size( ); ++client) {
        requests.at(client) = std::async(std::launch::async, [&, client] {
            auto id = "client-" + std::to_string(client);
            start.arrive_and_wait( );
            return service->reserve_session(
                {.request_id = id,
                 .connection = {.session_id = {.value = std::move(id)},
                                .generation = {.value = 1}}});
        });
    }

    std::optional<SessionAdmissionTicket> winner;
    for (auto& request : requests) {
        const auto RESULT = request.get( );
        if (const auto* ticket = std::get_if<SessionAdmissionTicket>(&RESULT)) {
            check(!winner.has_value( ));
            winner = *ticket;
        } else {
            const auto* failure = std::get_if<SessionReserveFailure>(&RESULT);
            check(failure != nullptr &&
                  *failure == SessionReserveFailure::NO_CAPACITY);
        }
    }

    const auto TICKET   = require_value(std::move(winner));
    const auto RESERVED = require_value(core.read_node(NODE, INCARNATION));
    check(RESERVED.active_sessions == 0 && RESERVED.pending_reservations == 1);
    auto binding = service->prepare_connection(TICKET.connection);
    check(binding && binding->bind_session(TICKET) == SessionBindResult::BOUND);
    auto close =
        std::async(std::launch::async, [&] { binding->close_session( ); });
    binding->close_session( );
    close.get( );
    const auto RELEASED = require_value(core.read_node(NODE, INCARNATION));
    check(RELEASED.active_sessions == 0 && RELEASED.pending_reservations == 0);
}

}  // namespace

int main( ) {
    check_delayed_inspection( );
    check_inflight_removal( );
    check_ticket_scope_and_cancel( );
    check_cancel_racing_bind( );
    check_reservations_racing_for_capacity( );
}
