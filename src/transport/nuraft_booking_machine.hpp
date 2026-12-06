/*
 * apply session booking commands when nuraft commits their log entries.
 * serialize a read as a committed command so the result comes from a
 * quorum. checkpoint applied state and its retry history before compacting
 * the log. transfer checkpoints as bounded objects and restore them
 * before nuraft replays the retained suffix.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_NURAFT_BOOKING_MACHINE_HPP
#define PATCHBAY_TRANSPORT_NURAFT_BOOKING_MACHINE_HPP

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstring>
#include <exception>
#include <libnuraft/buffer.hxx>
#include <libnuraft/raft_server.hxx>
#include <libnuraft/state_machine.hxx>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

#include "peer_booking_commands.hpp"
#include "raft_entry_wire.hpp"
#include "raft_sqlite_storage.hpp"

namespace patchbay::transport {
namespace detail {

/* serialize one command or one result into an owning raft buffer. */
template <typename Message>
[[nodiscard]] nuraft::ptr<nuraft::buffer> raft_message(const Message& message) {
    std::string wire;
    if (!message.SerializeToString(&wire)) {
        return nullptr;
    }
    auto buffer = nuraft::buffer::alloc(wire.size( ));
    if (!wire.empty( )) {
        std::memcpy(buffer->data_begin( ), wire.data( ), wire.size( ));
    }
    return buffer;
}

template <typename Message>
[[nodiscard]] std::optional<Message> read_raft_message(nuraft::buffer& buffer) {
    Message message;
    if (!std::in_range<int>(buffer.size( )) ||
        !message.ParseFromArray(buffer.data_begin( ),
                                static_cast<int>(buffer.size( )))) {
        return std::nullopt;
    }
    return message;
}

}  // namespace detail

class NuRaftBookingMachine final : public nuraft::state_machine {
public:
    NuRaftBookingMachine(std::shared_ptr<const PeerShardMap> layout,
                         std::size_t                         shard,
                         std::shared_ptr<RaftSqliteStorage>  durable,
                         CoordinationMode mode = CoordinationMode::PEER)
        : layout(std::move(layout)),
          shard(shard),
          mode(mode),
          disk(std::move(durable)),
          commands(std::make_unique<PeerBookingCommands>(this->layout, shard,
                                                         mode)) {
        if (auto saved = disk->read_checkpoint( )) {
            auto info = nuraft::snapshot::deserialize(
                *detail::to_buffer(saved->descriptor));
            if (!info || !matches(*info, *saved) ||
                !restore(*commands, saved->data)) {
                throw std::runtime_error(
                    "cannot restore raft authority checkpoint");
            }
            applied    = saved->index;
            checkpoint = std::make_shared<const Checkpoint>(std::move(*saved));
        }
    }

    nuraft::ptr<nuraft::buffer> commit(nuraft::ulong   index,
                                       nuraft::buffer& buffer) override {
        const std::scoped_lock LOCK(mutex);
        const auto             COMMAND =
            detail::read_raft_message<v1::BookingCommand>(buffer);
        const auto RESULT = COMMAND ? commands->apply(*COMMAND) : std::nullopt;
        applied           = index;
        return RESULT ? detail::raft_message(*RESULT) : nullptr;
    }

    void commit_config(nuraft::ulong index,
                       nuraft::ptr<nuraft::cluster_config>&) override {
        const std::scoped_lock LOCK(mutex);
        applied = index;
    }

    bool apply_snapshot(nuraft::snapshot& info) override {
        const std::scoped_lock LOCK(mutex);
        if (!incoming || !replacement || !matches(info, *incoming)) {
            return false;
        }
        commands   = std::move(replacement);
        checkpoint = std::move(incoming);
        applied    = checkpoint->index;
        return true;
    }

    nuraft::ptr<nuraft::snapshot> last_snapshot( ) override {
        const std::scoped_lock LOCK(mutex);
        return checkpoint ? nuraft::snapshot::deserialize(
                                *detail::to_buffer(checkpoint->descriptor))
                          : nullptr;
    }

    nuraft::ulong last_commit_index( ) override { return applied; }

    void create_snapshot(
        nuraft::snapshot&                         info,
        nuraft::async_result<bool>::handler_type& done) override {
        bool                        result = false;
        nuraft::ptr<std::exception> error;
        try {
            const std::scoped_lock LOCK(mutex);
            if (info.get_last_log_idx( ) == applied) {
                auto saved = std::make_shared<Checkpoint>(describe(info));
                if (commands->snapshot( ).SerializeToString(&saved->data)) {
                    info.set_size(saved->data.size( ));
                    saved->descriptor = detail::bytes(*info.serialize( ));
                    disk->save_checkpoint(*saved);
                    checkpoint = std::move(saved);
                    result     = true;
                }
            }
        } catch (const std::exception& failure) {
            error = nuraft::cs_new<std::runtime_error>(failure.what( ));
        }
        done(result, error);
    }

    int read_logical_snp_obj(nuraft::snapshot& info, void*& context,
                             nuraft::ulong                index,
                             nuraft::ptr<nuraft::buffer>& output,
                             bool&                        last) override {
        if (context == nullptr) {
            const std::scoped_lock LOCK(mutex);
            if (!checkpoint || !matches(info, *checkpoint)) {
                return -1;
            }
            context = std::make_unique<SnapshotRead>(checkpoint).release( );
        }
        const auto& saved = **static_cast<const SnapshotRead*>(context);
        if (!matches(info, saved) || index > saved.data.size( ) / CHUNK_BYTES) {
            return -1;
        }
        const auto OFFSET = index * CHUNK_BYTES;
        const auto DATA =
            std::string_view(saved.data).substr(OFFSET, CHUNK_BYTES);
        output = detail::to_buffer(DATA);
        last   = OFFSET + DATA.size( ) == saved.data.size( );
        return 0;
    }

    void free_user_snp_ctx(void*& context) override {
        const std::unique_ptr<SnapshotRead> RELEASED(
            static_cast<SnapshotRead*>(context));
        context = nullptr;
    }

    void save_logical_snp_obj(nuraft::snapshot& info, nuraft::ulong& index,
                              nuraft::buffer& data, bool first,
                              bool last) override {
        const std::scoped_lock LOCK(mutex);
        if (first) {
            incoming = std::make_shared<Checkpoint>(describe(info));
            replacement.reset( );
            disk->stage_checkpoint(nullptr);
        }
        if (!incoming || !matches(info, *incoming) ||
            info.size( ) >
                static_cast<std::size_t>((std::numeric_limits<int>::max)( )) ||
            index != incoming->data.size( ) / CHUNK_BYTES ||
            incoming->data.size( ) % CHUNK_BYTES != 0 ||
            data.size( ) > CHUNK_BYTES ||
            (!last && data.size( ) != CHUNK_BYTES) ||
            incoming->data.size( ) + data.size( ) > info.size( )) {
            incoming.reset( );
            return;
        }
        incoming->data.append(detail::bytes(data));
        if (last) {
            auto candidate =
                std::make_unique<PeerBookingCommands>(layout, shard, mode);
            if (incoming->data.size( ) != info.size( ) ||
                !restore(*candidate, incoming->data)) {
                incoming.reset( );
                return;
            }
            disk->stage_checkpoint(incoming);
            replacement = std::move(candidate);
        }
        ++index;
    }

private:
    using Checkpoint   = RaftSqliteStorage::Checkpoint;
    using SnapshotRead = std::shared_ptr<const Checkpoint>;
    static constexpr std::size_t CHUNK_BYTES = std::size_t{128} * 1024;

    [[nodiscard]] static Checkpoint describe(nuraft::snapshot& info) {
        return {.index      = info.get_last_log_idx( ),
                .term       = info.get_last_log_term( ),
                .descriptor = std::string(detail::bytes(*info.serialize( ))),
                .data       = {}};
    }

    [[nodiscard]] static bool matches(const nuraft::snapshot& info,
                                      const Checkpoint&       saved) {
        return info.get_last_log_idx( ) == saved.index &&
               info.get_last_log_term( ) == saved.term &&
               info.get_type( ) == nuraft::snapshot::logical_object;
    }

    [[nodiscard]] static bool restore(PeerBookingCommands& target,
                                      const std::string&   data) {
        v1::AuthoritySnapshot wire;
        return wire.ParseFromString(data) && target.restore(wire);
    }

    std::shared_ptr<const PeerShardMap>  layout;
    std::size_t                          shard;
    CoordinationMode                     mode;
    std::shared_ptr<RaftSqliteStorage>   disk;
    std::mutex                           mutex;
    std::unique_ptr<PeerBookingCommands> commands;
    SnapshotRead                         checkpoint;
    std::shared_ptr<Checkpoint>          incoming;
    std::unique_ptr<PeerBookingCommands> replacement;
    std::atomic<nuraft::ulong>           applied{0};
};

/* use blocking raft results and treat timed-out commands as unresolved. */
[[nodiscard]] inline std::optional<v1::BookingCommandResult>
submit_booking_command(nuraft::raft_server&      leader,
                       const v1::BookingCommand& command) {
    const auto REQUEST = detail::raft_message(command);
    if (!REQUEST) {
        return std::nullopt;
    }
    const auto COMMIT = leader.append_entries({REQUEST});
    if (!COMMIT || COMMIT->get_result_code( ) != nuraft::cmd_result_code::OK) {
        return std::nullopt;
    }
    const auto RESULT = COMMIT->get( );
    return RESULT ? detail::read_raft_message<v1::BookingCommandResult>(*RESULT)
                  : std::nullopt;
}

}  // namespace patchbay::transport

#endif
