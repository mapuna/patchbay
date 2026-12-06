/*
 * apply a committed booking command to one session shard. use the same
 * conditional reserve and reply rules as the local authority. route by
 * the session id, including on a read, and return the record that resulted
 * from applying the command.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_BOOKING_COMMANDS_HPP
#define PATCHBAY_TRANSPORT_PEER_BOOKING_COMMANDS_HPP

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "../peer_shard_map.hpp"
#include "../session_booking_authority.hpp"
#include "peer_source_commands.hpp"
#include "session_booking_wire.hpp"
#include "worker_directory.hpp"

namespace patchbay::transport {

class PeerBookingCommands {
public:
    PeerBookingCommands(std::shared_ptr<const PeerShardMap> layout,
                        std::size_t                         shard_index,
                        CoordinationMode mode = CoordinationMode::PEER)
        : shards(std::move(layout)),
          index(shard_index),
          mode(mode),
          sources(shards ? shards->cluster_id( ) : std::string{ }, mode) {
        if (!shards) {
            throw std::invalid_argument("missing peer shard map");
        }
        static_cast<void>(shards->voters(index));
    }

    [[nodiscard]] v1::AuthoritySnapshot snapshot( ) const {
        v1::AuthoritySnapshot wire;
        wire.set_version(SNAPSHOT_VERSION);
        wire.set_cluster_id(shards->cluster_id( ));
        wire.set_shard(index);
        wire.set_mode(static_cast<std::uint32_t>(mode));
        const auto SAVED = bookings.checkpoint( );
        for (const auto& [connection, booking] : SAVED.bookings) {
            auto& entry           = *wire.add_bookings( );
            *entry.mutable_key( ) = encode_reservation_key(booking.key);
            entry.set_revision(booking.revision);
            if (booking.result) {
                entry.set_outcome(
                    encode_booking_outcome(*booking.result)
                        .value_or(v1::BOOKING_OUTCOME_UNSPECIFIED));
            }
        }
        for (const auto& id : SAVED.used_reservation_ids) {
            wire.add_reservation_ids(id);
        }
        for (const auto& [id, request] : requests) {
            auto& entry = *wire.add_requests( );
            entry.set_arguments(request.arguments);
            entry.set_exhausted(request.exhausted);
            if (request.ticket) {
                *entry.mutable_ticket( ) = *request.ticket;
            }
        }
        for (const auto& worker : directory.history( )) {
            *wire.add_workers( ) = worker;
        }
        sources.save(wire);
        return wire;
    }

    [[nodiscard]] bool restore(const v1::AuthoritySnapshot& wire) {
        if (wire.version( ) != SNAPSHOT_VERSION ||
            wire.cluster_id( ) != shards->cluster_id( ) ||
            wire.shard( ) != index ||
            wire.mode( ) != static_cast<std::uint32_t>(mode) ||
            (index != 0 && !wire.workers( ).empty( ))) {
            return false;
        }
        LocalSessionBookingAuthority::Checkpoint saved;
        saved.used_reservation_ids.insert(wire.reservation_ids( ).begin( ),
                                          wire.reservation_ids( ).end( ));
        for (const auto& entry : wire.bookings( )) {
            const auto KEY     = decode_reservation_key(entry.key( ));
            auto       outcome = decode_booking_outcome(entry.outcome( ));
            if (!KEY || !contains(KEY->session_id) ||
                !saved.used_reservation_ids.contains(
                    KEY->reservation_id.value) ||
                (!outcome &&
                 entry.outcome( ) != v1::BOOKING_OUTCOME_UNSPECIFIED) ||
                !saved.bookings
                     .try_emplace(
                         std::make_tuple(KEY->session_id,
                                         KEY->session_generation),
                         SessionBookingRecord{.key      = *KEY,
                                              .revision = entry.revision( ),
                                              .result   = outcome})
                     .second) {
                return false;
            }
        }
        for (const auto& entry : wire.requests( )) {
            v1::BookingCommand::Request request;
            if (!request.ParseFromString(entry.arguments( )) ||
                request.request_id( ).empty( ) ||
                shards->request_shard(request.request_id( )) != index ||
                !requests
                     .try_emplace(
                         request.request_id( ),
                         RequestState{
                             .arguments = entry.arguments( ),
                             .ticket    = entry.has_ticket( )
                                              ? std::optional{entry.ticket( )}
                                              : std::nullopt,
                             .exhausted = entry.exhausted( )})
                     .second) {
                return false;
            }
        }
        bookings.restore(std::move(saved));
        return directory.restore(wire.workers( )) &&
               sources.load(wire, *shards, index);
    }

    [[nodiscard]] std::optional<v1::BookingCommandResult> apply(
        const v1::BookingCommand& command) {
        switch (command.action_case( )) {
            case v1::BookingCommand::kRead:
                return read(command.read( ));
            case v1::BookingCommand::kPropose:
                return propose(command.propose( ));
            case v1::BookingCommand::kObserve:
                return observe(command.observe( ));
            case v1::BookingCommand::kRequest:
                return remember(command.request( ));
            case v1::BookingCommand::kSource:
                return apply_source(command.source( ));
            case v1::BookingCommand::kWorker:
                return apply_worker(command.worker( ));
            case v1::BookingCommand::kAuthorityBarrier:
                return v1::BookingCommandResult{ };
            case v1::BookingCommand::ACTION_NOT_SET:
                return std::nullopt;
        }
        return std::nullopt;
    }

private:
    static constexpr std::uint32_t                        SNAPSHOT_VERSION = 1;
    [[nodiscard]] std::optional<v1::BookingCommandResult> apply_worker(
        const v1::WorkerCommand& command) {
        if (index != 0) {
            return std::nullopt;
        }
        v1::BookingCommandResult result;
        *result.mutable_worker( ) = directory.apply(command);
        return result;
    }

    [[nodiscard]] std::optional<v1::BookingCommandResult> apply_source(
        const v1::SourceCommand& command) {
        if (!command.has_list( ) &&
            shards->shard(SourceId{.value = command.source_id( )}) != index) {
            return std::nullopt;
        }
        v1::BookingCommandResult result;
        *result.mutable_source( ) = sources.apply(command);
        return result;
    }

    [[nodiscard]] bool contains(const SessionId& id) const {
        return !id.value.empty( ) && shards->shard(id) == index;
    }

    [[nodiscard]] v1::BookingCommandResult record(
        const SessionId& session, SessionGeneration generation) const {
        v1::BookingCommandResult result;
        const auto CURRENT = bookings.read_current(session, generation);
        if (CURRENT) {
            auto* item            = result.mutable_record( );
            *item->mutable_key( ) = encode_reservation_key(CURRENT->key);
            item->set_revision(CURRENT->revision);
            if (CURRENT->result) {
                item->set_outcome(
                    encode_booking_outcome(*CURRENT->result)
                        .value_or(v1::BOOKING_OUTCOME_UNSPECIFIED));
            }
        }
        return result;
    }

    [[nodiscard]] std::optional<v1::BookingCommandResult> read(
        const v1::BookingCommand::Read& request) const {
        const SessionId ID{.value = request.session_id( )};
        if (!contains(ID) || !request.has_generation( )) {
            return std::nullopt;
        }
        return record(ID, SessionGeneration{.value = request.generation( )});
    }

    [[nodiscard]] std::optional<v1::BookingCommandResult> propose(
        const v1::BookingCommand::Propose& request) {
        const auto KEY = decode_reservation_key(request.key( ));
        if (!KEY || !contains(KEY->session_id)) {
            return std::nullopt;
        }
        const auto DECISION = bookings.commit_booking(
            *KEY, request.has_expected_revision( )
                      ? std::optional{request.expected_revision( )}
                      : std::nullopt);
        auto result = record(KEY->session_id, KEY->session_generation);
        result.set_decision(static_cast<std::uint32_t>(DECISION));
        return result;
    }

    [[nodiscard]] std::optional<v1::BookingCommandResult> observe(
        const v1::BookingCommand::Observe& request) {
        const auto& reply   = request.reply( );
        const auto  KEY     = decode_reservation_key(reply.key( ));
        const auto  OUTCOME = decode_booking_outcome(reply.outcome( ));
        if (!KEY || !contains(KEY->session_id) || !OUTCOME ||
            !request.has_expected_revision( ) ||
            reply.responder( ).cluster_id( ) != shards->cluster_id( ) ||
            reply.responder( ).process( ).node_id( ) !=
                KEY->serving_node_id.value ||
            reply.responder( ).process( ).incarnation( ) !=
                KEY->serving_incarnation.value) {
            return std::nullopt;
        }
        const auto DECISION = bookings.submit_reply(
            *KEY, request.expected_revision( ),
            {.authenticated_node_id     = KEY->serving_node_id,
             .authenticated_incarnation = KEY->serving_incarnation,
             .reply                     = SessionBookingReply{*KEY, *OUTCOME}});
        auto result = record(KEY->session_id, KEY->session_generation);
        result.set_decision(static_cast<std::uint32_t>(DECISION));
        return result;
    }

    [[nodiscard]] std::optional<v1::BookingCommandResult> remember(
        const v1::BookingCommand::Request& request) {
        if (request.request_id( ).empty( ) || request.session_id( ).empty( ) ||
            !request.has_generation( ) ||
            shards->request_shard(request.request_id( )) != index) {
            return std::nullopt;
        }
        if (request.has_ticket( )) {
            const auto KEY = decode_reservation_key(request.ticket( ));
            if (!KEY || KEY->session_id.value != request.session_id( ) ||
                KEY->session_generation.value != request.generation( )) {
                return std::nullopt;
            }
        }
        auto identity = request;
        identity.clear_ticket( );
        identity.clear_exhausted( );
        const auto ARGUMENTS = identity.SerializeAsString( );
        auto&      saved     = requests
                          .try_emplace(request.request_id( ),
                                       RequestState{.arguments = ARGUMENTS})
                          .first->second;
        v1::BookingCommandResult result;
        const bool               MATCHES = saved.arguments == ARGUMENTS;
        result.set_request_matches(MATCHES);
        if (!MATCHES) {
            return result;
        }
        if (!saved.ticket && !saved.exhausted && request.has_ticket( )) {
            saved.ticket = request.ticket( );
        }
        if (request.exhausted( ) && !saved.ticket) {
            saved.exhausted = true;
        }
        if (saved.ticket) {
            *result.mutable_request_ticket( ) = *saved.ticket;
        }
        result.set_request_exhausted(saved.exhausted);
        return result;
    }

    std::shared_ptr<const PeerShardMap> shards;
    std::size_t                         index;
    CoordinationMode                    mode;
    LocalSessionBookingAuthority        bookings;
    PeerSourceCommands                  sources;
    WorkerDirectory                     directory;

    struct RequestState {
        std::string                       arguments;
        std::optional<v1::ReservationKey> ticket    = std::nullopt;
        bool                              exhausted = false;
    };

    std::map<std::string, RequestState> requests;
};

}  // namespace patchbay::transport

#endif
