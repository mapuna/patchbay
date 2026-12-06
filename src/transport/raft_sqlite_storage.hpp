/*
 * retain one replica's term, vote, configuration, and log in sqlite. open
 * an existing replica only when its stored lineage matches the configured
 * cluster, shard, voter, and bootstrap members. write synchronously so raft
 * acknowledges a log entry only after the transaction commits.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_RAFT_SQLITE_STORAGE_HPP
#define PATCHBAY_TRANSPORT_RAFT_SQLITE_STORAGE_HPP

#include <cstdint>
#include <filesystem>
#include <libnuraft/cluster_config.hxx>
#include <libnuraft/log_store.hxx>
#include <libnuraft/srv_state.hxx>
#include <libnuraft/state_mgr.hxx>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace patchbay::transport {

enum class RaftStorageMode : std::uint8_t { CREATE, REOPEN };

class RaftSqliteStorage final
    : public nuraft::state_mgr,
      public nuraft::log_store,
      public std::enable_shared_from_this<RaftSqliteStorage> {
public:
    struct Checkpoint {
        nuraft::ulong index = 0;
        nuraft::ulong term  = 0;
        std::string   descriptor;
        std::string   data;
    };

    RaftSqliteStorage(const std::filesystem::path& database,
                      RaftStorageMode mode, const std::string& cluster,
                      std::size_t shard, nuraft::int32 voter,
                      const nuraft::cluster_config& bootstrap,
                      std::string_view              standby_lineage = { });
    RaftSqliteStorage(const RaftSqliteStorage&)            = delete;
    RaftSqliteStorage& operator=(const RaftSqliteStorage&) = delete;
    RaftSqliteStorage(RaftSqliteStorage&&)                 = delete;
    RaftSqliteStorage& operator=(RaftSqliteStorage&&)      = delete;
    ~RaftSqliteStorage( ) override;

    nuraft::ptr<nuraft::cluster_config> load_config( ) override;
    void save_config(const nuraft::cluster_config& config) override;
    void save_state(const nuraft::srv_state& state) override;
    nuraft::ptr<nuraft::srv_state> read_state( ) override;
    nuraft::ptr<nuraft::log_store> load_log_store( ) override;
    nuraft::int32                  server_id( ) override { return id; }
    void                           system_exit(int) override;

    nuraft::ulong                  next_slot( ) const override;
    nuraft::ulong                  start_index( ) const override;
    nuraft::ptr<nuraft::log_entry> last_entry( ) const override;
    nuraft::ulong append(nuraft::ptr<nuraft::log_entry>& entry) override;
    void          write_at(nuraft::ulong                   index,
                           nuraft::ptr<nuraft::log_entry>& entry) override;
    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> log_entries(
        nuraft::ulong first, nuraft::ulong end) override;
    nuraft::ptr<nuraft::log_entry> entry_at(nuraft::ulong index) override;
    nuraft::ulong                  term_at(nuraft::ulong index) override;
    nuraft::ptr<nuraft::buffer>    pack(nuraft::ulong index,
                                        nuraft::int32 count) override;
    void apply_pack(nuraft::ulong index, nuraft::buffer& entries) override;
    bool compact(nuraft::ulong last) override;
    bool flush( ) override { return true; }

    [[nodiscard]] std::optional<Checkpoint> read_checkpoint( ) const;
    void save_checkpoint(const Checkpoint& checkpoint);
    void stage_checkpoint(std::shared_ptr<const Checkpoint> checkpoint);

private:
    struct Database;
    nuraft::int32             id;
    std::unique_ptr<Database> disk;
};

}  // namespace patchbay::transport

#endif
