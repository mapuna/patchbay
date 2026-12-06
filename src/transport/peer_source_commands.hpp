/*
 * apply replicated source commands on the source's home shard. reuse the
 * source lifecycle checks from the in-memory authority, deduplicate each
 * mutation by source and request id, and expose revisioned directory reads.
 * applying a command records intent and never calls a host adapter.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_SOURCE_COMMANDS_HPP
#define PATCHBAY_TRANSPORT_PEER_SOURCE_COMMANDS_HPP

#include <cstddef>
#include <map>
#include <optional>
#include <string>
#include <tuple>

#include "../peer_shard_map.hpp"
#include "../source_authority_state.hpp"
#include "source_authority_wire.hpp"

namespace patchbay::transport {

class PeerSourceCommands {
public:
    PeerSourceCommands(std::string cluster, CoordinationMode mode)
        : state(CoreOptions{.cluster_id = std::move(cluster), .mode = mode}) {}

    void save(v1::AuthoritySnapshot& wire) const {
        const auto SAVED = state.checkpoint( );
        wire.set_directory_revision(SAVED.directory_revision);
        for (const auto& id : SAVED.attempt_ids) {
            wire.add_attempt_ids(id);
        }
        for (const auto& [id, source] : SAVED.sources) {
            auto& entry = *wire.add_sources( );
            *entry.mutable_record( ) =
                encode_source_record(id, source.snapshot);
            entry.set_directory_revision(source.directory_revision);
            entry.set_last_generation(source.last_generation.value);
            if (source.attempt_stream) {
                entry.set_attempt_stream(source.attempt_stream->value);
            }
            for (const auto& stream : source.stream_ids) {
                entry.add_stream_ids(stream);
            }
        }
        for (const auto& [identity, command] : commands) {
            auto& entry = *wire.add_source_replies( );
            entry.set_command(command.input);
            *entry.mutable_result( ) = command.result;
        }
    }

    [[nodiscard]] bool load(const v1::AuthoritySnapshot& wire,
                            const PeerShardMap& layout, std::size_t shard) {
        SourceAuthorityState::Checkpoint saved;
        saved.directory_revision = wire.directory_revision( );
        saved.attempt_ids.insert(wire.attempt_ids( ).begin( ),
                                 wire.attempt_ids( ).end( ));
        for (const auto& entry : wire.sources( )) {
            auto record = decode_source_record(entry.record( ));
            if (!record || layout.shard(record->id) != shard ||
                entry.directory_revision( ) > saved.directory_revision) {
                return false;
            }
            auto [at, inserted] =
                saved.sources.try_emplace(std::move(record->id));
            if (!inserted) {
                return false;
            }
            auto& source                 = at->second;
            source.snapshot              = std::move(record->source);
            source.directory_revision    = entry.directory_revision( );
            source.last_generation.value = entry.last_generation( );
            if (entry.has_attempt_stream( )) {
                source.attempt_stream =
                    StreamInstanceId{.value = entry.attempt_stream( )};
            }
            source.stream_ids.insert(entry.stream_ids( ).begin( ),
                                     entry.stream_ids( ).end( ));
        }
        for (const auto& entry : wire.source_replies( )) {
            v1::SourceCommand command;
            if (!command.ParseFromString(entry.command( )) ||
                command.request_id( ).empty( )) {
                return false;
            }
            SourceId id{.value = command.source_id( )};
            if (id.value.empty( ) || layout.shard(id) != shard ||
                !commands
                     .try_emplace(
                         std::make_pair(std::move(id), command.request_id( )),
                         CommandResult{.input  = entry.command( ),
                                       .result = entry.result( )})
                     .second) {
                return false;
            }
        }
        state.restore(std::move(saved));
        return true;
    }

    [[nodiscard]] v1::SourceCommandResult apply(
        const v1::SourceCommand& command) {
        if (command.has_list( )) {
            return directory(command.list( ));
        }
        const SourceId ID{.value = command.source_id( )};
        if (ID.value.empty( )) {
            return encode({.status = CoreStatus::INVALID});
        }
        if (command.has_read( )) {
            return read(ID);
        }
        if (command.request_id( ).empty( )) {
            return encode({.status = CoreStatus::INVALID});
        }
        auto       identity = std::make_pair(ID, command.request_id( ));
        const auto SAVED    = commands.find(identity);
        auto       input    = command.SerializeAsString( );
        if (SAVED != commands.end( )) {
            return SAVED->second.input == input
                       ? SAVED->second.result
                       : encode({.status = CoreStatus::CONFLICT});
        }

        auto result = encode(mutate(ID, command));
        if (const auto SNAPSHOT = state.sources( ).read_source(ID)) {
            *result.mutable_source( ) = encode_source_record(ID, *SNAPSHOT);
        }
        commands.emplace(
            std::move(identity),
            CommandResult{.input = std::move(input), .result = result});
        return result;
    }

private:
    struct CommandResult {
        std::string             input;
        v1::SourceCommandResult result;
    };

    [[nodiscard]] static v1::SourceCommandResult encode(CoreUpdate update) {
        v1::SourceCommandResult result;
        result.set_status(static_cast<std::uint32_t>(update.status));
        result.set_revision(update.revision);
        return result;
    }

    [[nodiscard]] v1::SourceCommandResult read(const SourceId& id) const {
        const auto SNAPSHOT = state.sources( ).read_source(id);
        if (!SNAPSHOT) {
            return encode({.status = CoreStatus::UNAVAILABLE});
        }
        auto result = encode(
            {.status = CoreStatus::UNCHANGED, .revision = SNAPSHOT->revision});
        *result.mutable_source( ) = encode_source_record(id, *SNAPSHOT);
        return result;
    }

    [[nodiscard]] v1::SourceCommandResult directory(
        const v1::SourceCommand::List& command) const {
        constexpr std::size_t PAGE_RECORDS = 64;
        constexpr std::size_t PAGE_BYTES   = std::size_t{1024} * 1024;
        const auto CHANGES = state.page(command.cursor( ), PAGE_RECORDS + 1);
        if (!CHANGES) {
            return encode({.status = CoreStatus::STALE_REVISION});
        }
        auto        result = encode({.status = CoreStatus::UNCHANGED});
        std::size_t bytes  = 0;
        auto        cursor = command.cursor( );
        for (const auto& item : CHANGES->items) {
            auto record =
                encode_source_record(item.entry.id, item.entry.source);
            bytes += record.ByteSizeLong( );
            if (result.entries_size( ) >= static_cast<int>(PAGE_RECORDS) ||
                (bytes > PAGE_BYTES && result.entries_size( ) > 0)) {
                result.set_cursor(cursor);
                result.set_more(true);
                return result;
            }
            *result.add_entries( ) = std::move(record);
            cursor                 = item.revision;
        }
        result.set_cursor(CHANGES->cursor);
        return result;
    }

    [[nodiscard]] CoreUpdate mutate(const SourceId&          id,
                                    const v1::SourceCommand& command) {
        if (command.has_register_definition( )) {
            return state.sources( ).register_source(
                id, command.register_definition( ),
                command.has_expected_revision( )
                    ? std::optional{command.expected_revision( )}
                    : std::nullopt);
        }
        if (!command.has_expected_revision( )) {
            return {.status = CoreStatus::INVALID};
        }
        const auto REVISION = command.expected_revision( );
        switch (command.operation_case( )) {
            case v1::SourceCommand::kUpdateDefinition:
                return state.sources( ).update_source(
                    id, REVISION, command.update_definition( ));
            case v1::SourceCommand::kAssign:
                return state.assign(
                    id, REVISION, NodeId{.value = command.assign( ).node_id( )},
                    NodeIncarnation{.value = command.assign( ).incarnation( )});
            case v1::SourceCommand::kAuthorizeAttempt:
                return state.sources( )
                    .authorize_attempt(
                        id, REVISION,
                        UpstreamAttemptId{.value =
                                              command.authorize_attempt( )})
                    .update;
            case v1::SourceCommand::kRetire:
                return retire(id, REVISION, command.retire( ));
            case v1::SourceCommand::kRemove:
                return state.sources( ).remove_source(id, REVISION);
            case v1::SourceCommand::kBeginDispatch:
                return begin(id, REVISION, command.begin_dispatch( ));
            case v1::SourceCommand::kObserve:
                return observe(id, REVISION, command.observe( ));
            default:
                return {.status = CoreStatus::INVALID};
        }
    }

    [[nodiscard]] CoreUpdate retire(const SourceId& id, std::uint64_t revision,
                                    const v1::SourceAttemptRecord& wire) {
        const auto ATTEMPT = decode_attempt(wire);
        if (!ATTEMPT || ATTEMPT->assignment.source_id != id) {
            return {.status = CoreStatus::INVALID};
        }
        return state.sources( ).begin_retirement(*ATTEMPT, revision);
    }

    [[nodiscard]] CoreUpdate begin(const SourceId& id, std::uint64_t revision,
                                   const v1::SourceCommand::Begin& command) {
        const auto ATTEMPT = decode_attempt(command.attempt( ));
        if (!ATTEMPT || ATTEMPT->assignment.source_id != id) {
            return {.status = CoreStatus::INVALID};
        }
        switch (command.operation( )) {
            case v1::SourceCommand::DISPATCH_ACQUIRE:
                return state.begin_dispatch(*ATTEMPT, revision,
                                            SourceDispatchKind::ACQUIRE);
            case v1::SourceCommand::DISPATCH_RETIRE:
                return state.begin_dispatch(*ATTEMPT, revision,
                                            SourceDispatchKind::RETIRE);
            case v1::SourceCommand::DISPATCH_INSPECT:
                return state.begin_dispatch(*ATTEMPT, revision,
                                            SourceDispatchKind::INSPECT);
            default:
                return {.status = CoreStatus::INVALID};
        }
    }

    [[nodiscard]] CoreUpdate observe(const SourceId& id, std::uint64_t revision,
                                     const v1::SourceObservationRecord& wire) {
        const auto OBSERVATION = decode_observation(wire);
        if (!OBSERVATION || OBSERVATION->attempt.assignment.source_id != id) {
            return {.status = CoreStatus::INVALID};
        }
        return state.sources( ).record_observation(*OBSERVATION, revision);
    }

    SourceAuthorityState                                      state;
    std::map<std::pair<SourceId, std::string>, CommandResult> commands;
};

}  // namespace patchbay::transport

#endif
