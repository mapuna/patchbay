/*
 * write raft state and log entries as synchronous sqlite transactions.
 * serialize suffix replacement with append and preserve the payload,
 * timestamp, and checksum of each entry. persist the checkpoint before
 * pruning a prefix. install a received checkpoint and prune its prefix
 * in one transaction so reopening always finds enough state to recover.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include "raft_sqlite_storage.hpp"

#include <sqlite3.h>

#include <algorithm>
#include <bit>
#include <charconv>
#include <cstdlib>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include "raft_entry_wire.hpp"

namespace patchbay::transport {
namespace {

using detail::bytes;
using detail::decode_entry;
using detail::encode_entry;
using detail::to_buffer;

class Statement {
public:
    Statement(sqlite3* db, const char* sql) : database(db) {
        check(sqlite3_prepare_v2(db, sql, -1, &statement, nullptr));
    }

    Statement(const Statement&)            = delete;
    Statement& operator=(const Statement&) = delete;
    Statement(Statement&&)                 = delete;
    Statement& operator=(Statement&&)      = delete;
    ~Statement( ) { sqlite3_finalize(statement); }

    void index(int parameter, nuraft::ulong value) {
        if (!std::in_range<sqlite3_int64>(value)) {
            throw std::overflow_error("raft log index exceeds sqlite range");
        }
        check(sqlite3_bind_int64(statement, parameter,
                                 static_cast<sqlite3_int64>(value)));
    }

    void text(int parameter, const char* value) {
        check(
            sqlite3_bind_text(statement, parameter, value, -1, SQLITE_STATIC));
    }

    void blob(int parameter, std::string_view value) {
        check(sqlite3_bind_blob64(statement, parameter,
                                  value.empty( ) ? "" : value.data( ),
                                  value.size( ), SQLITE_TRANSIENT));
    }

    [[nodiscard]] bool row( ) {
        const int STATUS = sqlite3_step(statement);
        if (STATUS == SQLITE_ROW) {
            return true;
        }
        if (STATUS != SQLITE_DONE) {
            check(STATUS);
        }
        return false;
    }

    [[nodiscard]] nuraft::ulong column_index(int position) const {
        const auto VALUE = sqlite3_column_int64(statement, position);
        if (!std::in_range<nuraft::ulong>(VALUE)) {
            throw std::runtime_error("corrupt raft log index");
        }
        return static_cast<nuraft::ulong>(VALUE);
    }

    [[nodiscard]] std::string column_blob(int position) const {
        const auto LENGTH = sqlite3_column_bytes(statement, position);
        if (LENGTH == 0) {
            return { };
        }
        const auto* bytes =
            static_cast<const char*>(sqlite3_column_blob(statement, position));
        if (bytes == nullptr) {
            throw std::runtime_error("invalid raft storage blob");
        }
        return {bytes, static_cast<std::size_t>(LENGTH)};
    }

private:
    void check(int status) const {
        if (status != SQLITE_OK) {
            throw std::runtime_error(sqlite3_errmsg(database));
        }
    }

    sqlite3*      database;
    sqlite3_stmt* statement = nullptr;
};

v1::StoredRaftEntry read_entry(const std::string& value) {
    v1::StoredRaftEntry entry;
    if (!entry.ParseFromString(value)) {
        throw std::runtime_error("corrupt raft log entry");
    }
    return entry;
}

}  // namespace

struct RaftSqliteStorage::Database {
    explicit Database(const std::filesystem::path& path, RaftStorageMode mode) {
        const auto NAME       = path.u8string( );
        sqlite3*   connection = nullptr;
        const int  FLAGS =
            SQLITE_OPEN_READWRITE |
            (mode == RaftStorageMode::CREATE ? SQLITE_OPEN_CREATE : 0);
        const int STATUS =
            sqlite3_open_v2(std::bit_cast<const char*>(NAME.c_str( )),
                            &connection, FLAGS, nullptr);
        db.reset(connection);
        if (STATUS != SQLITE_OK) {
            throw std::runtime_error("could not open raft storage");
        }
        exec("PRAGMA locking_mode=EXCLUSIVE");
        exec("PRAGMA synchronous=FULL");
    }

    void exec(const char* sql) const {
        if (sqlite3_exec(db.get( ), sql, nullptr, nullptr, nullptr) !=
            SQLITE_OK) {
            throw std::runtime_error(sqlite3_errmsg(db.get( )));
        }
    }

    template <typename Operation>
    void transaction(const Operation& operation) {
        exec("BEGIN EXCLUSIVE");
        try {
            operation( );
            exec("COMMIT");
        } catch (...) {
            sqlite3_exec(db.get( ), "ROLLBACK", nullptr, nullptr, nullptr);
            throw;
        }
    }

    void write(const char* key, std::string_view value) const {
        Statement sql(db.get( ),
                      "INSERT INTO state VALUES (?1, ?2) "
                      "ON CONFLICT(key) DO UPDATE SET value=excluded.value");
        sql.text(1, key);
        sql.blob(2, value);
        static_cast<void>(sql.row( ));
    }

    [[nodiscard]] std::optional<std::string> read(const char* key) const {
        Statement sql(db.get( ), "SELECT value FROM state WHERE key=?1");
        sql.text(1, key);
        return sql.row( ) ? std::optional{sql.column_blob(0)} : std::nullopt;
    }

    [[nodiscard]] nuraft::ulong next( ) const {
        Statement sql(db.get( ), "SELECT coalesce(max(idx), 0) FROM log");
        static_cast<void>(sql.row( ));
        return (std::max)(sql.column_index(0) + 1, floor);
    }

    void insert(nuraft::ulong index, const v1::StoredRaftEntry& entry) const {
        Statement sql(db.get( ), "INSERT INTO log VALUES (?1, ?2)");
        sql.index(1, index);
        sql.blob(2, entry.SerializeAsString( ));
        static_cast<void>(sql.row( ));
    }

    void truncate(nuraft::ulong index) const {
        if (index < floor || index > next( )) {
            throw std::out_of_range("cannot create a gap in the raft log");
        }
        Statement sql(db.get( ), "DELETE FROM log WHERE idx>=?1");
        sql.index(1, index);
        static_cast<void>(sql.row( ));
    }

    [[nodiscard]] std::optional<v1::StoredRaftEntry> entry(
        nuraft::ulong index) const {
        Statement sql(db.get( ), "SELECT value FROM log WHERE idx=?1");
        sql.index(1, index);
        return sql.row( ) ? std::optional{read_entry(sql.column_blob(0))}
                          : std::nullopt;
    }

    [[nodiscard]] nuraft::ulong read_index(const char*   key,
                                           nuraft::ulong fallback) const {
        const auto VALUE = read(key);
        if (!VALUE) {
            return fallback;
        }
        nuraft::ulong     index  = 0;
        const auto* const END    = std::to_address(VALUE->end( ));
        const auto        PARSED = std::from_chars(VALUE->data( ), END, index);
        if (PARSED.ec != std::errc{ } || PARSED.ptr != END) {
            throw std::runtime_error("invalid raft checkpoint index");
        }
        return index;
    }

    void persist(const Checkpoint& checkpoint) const {
        write("snapshot-index", std::to_string(checkpoint.index));
        write("snapshot-term", std::to_string(checkpoint.term));
        write("snapshot-descriptor", checkpoint.descriptor);
        write("snapshot-data", checkpoint.data);
    }

    nuraft::ulong                     floor          = 1;
    nuraft::ulong                     snapshot_index = 0;
    nuraft::ulong                     snapshot_term  = 0;
    std::shared_ptr<const Checkpoint> staged;

    mutable std::mutex                                 mutex;
    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> db{nullptr,
                                                          &sqlite3_close};
};

RaftSqliteStorage::RaftSqliteStorage(const std::filesystem::path& database,
                                     RaftStorageMode              mode,
                                     const std::string&           cluster,
                                     std::size_t shard, nuraft::int32 voter,
                                     const nuraft::cluster_config& bootstrap,
                                     std::string_view standby_lineage)
    : id(voter), disk(std::make_unique<Database>(database, mode)) {
    const auto  CONFIG  = bootstrap.serialize( );
    std::string lineage = std::to_string(cluster.size( )) + ":" + cluster;
    lineage += ":" + std::to_string(shard) + ":" + std::to_string(voter) + ":";
    lineage.append(bytes(*CONFIG));
    if (!standby_lineage.empty( )) {
        lineage.append(standby_lineage);
    }
    disk->transaction([&] {
        if (mode == RaftStorageMode::CREATE) {
            disk->exec(
                "CREATE TABLE state (key TEXT PRIMARY KEY, value BLOB NOT "
                "NULL)");
            disk->exec(
                "CREATE TABLE log (idx INTEGER PRIMARY KEY, value BLOB NOT "
                "NULL)");
            disk->write("lineage-v1", lineage);
            disk->write("configuration", bytes(*CONFIG));
        } else if (disk->read("lineage-v1") != lineage) {
            throw std::runtime_error("raft storage has a different lineage");
        }
    });
    disk->floor          = disk->read_index("log-floor", 1);
    disk->snapshot_index = disk->read_index("snapshot-index", 0);
    disk->snapshot_term  = disk->read_index("snapshot-term", 0);
    if (disk->floor == 0 || disk->floor - 1 > disk->snapshot_index) {
        throw std::runtime_error("raft log floor has no matching checkpoint");
    }
}

RaftSqliteStorage::~RaftSqliteStorage( ) = default;

nuraft::ptr<nuraft::cluster_config> RaftSqliteStorage::load_config( ) {
    const std::scoped_lock LOCK(disk->mutex);
    const auto             CONFIG = disk->read("configuration");
    if (!CONFIG) {
        throw std::runtime_error("raft storage lacks a configuration");
    }
    return nuraft::cluster_config::deserialize(*to_buffer(*CONFIG));
}

void RaftSqliteStorage::save_config(const nuraft::cluster_config& config) {
    const std::scoped_lock LOCK(disk->mutex);
    disk->write("configuration", bytes(*config.serialize( )));
}

void RaftSqliteStorage::save_state(const nuraft::srv_state& state) {
    const std::scoped_lock LOCK(disk->mutex);
    disk->write("vote", bytes(*state.serialize( )));
}

nuraft::ptr<nuraft::srv_state> RaftSqliteStorage::read_state( ) {
    const std::scoped_lock LOCK(disk->mutex);
    const auto             STATE = disk->read("vote");
    return STATE ? nuraft::srv_state::deserialize(*to_buffer(*STATE)) : nullptr;
}

nuraft::ptr<nuraft::log_store> RaftSqliteStorage::load_log_store( ) {
    return shared_from_this( );
}

void RaftSqliteStorage::system_exit(int) { std::abort( ); }

nuraft::ulong RaftSqliteStorage::next_slot( ) const {
    const std::scoped_lock LOCK(disk->mutex);
    return disk->next( );
}

nuraft::ulong RaftSqliteStorage::start_index( ) const {
    const std::scoped_lock LOCK(disk->mutex);
    return disk->floor;
}

nuraft::ptr<nuraft::log_entry> RaftSqliteStorage::last_entry( ) const {
    const std::scoped_lock LOCK(disk->mutex);
    const auto             LAST = disk->next( ) - 1;
    if (LAST < disk->floor) {
        const auto TERM =
            LAST == disk->snapshot_index ? disk->snapshot_term : 0;
        return nuraft::cs_new<nuraft::log_entry>(TERM,
                                                 nuraft::buffer::alloc(0));
    }
    const auto ENTRY = disk->entry(LAST);
    if (!ENTRY) {
        throw std::runtime_error("raft storage lacks its final log entry");
    }
    return decode_entry(*ENTRY);
}

nuraft::ulong RaftSqliteStorage::append(nuraft::ptr<nuraft::log_entry>& entry) {
    const std::scoped_lock LOCK(disk->mutex);
    const auto             INDEX = disk->next( );
    disk->insert(INDEX, encode_entry(*entry));
    return INDEX;
}

void RaftSqliteStorage::write_at(nuraft::ulong                   index,
                                 nuraft::ptr<nuraft::log_entry>& entry) {
    const auto             WIRE = encode_entry(*entry);
    const std::scoped_lock LOCK(disk->mutex);
    disk->transaction([&] {
        disk->truncate(index);
        disk->insert(index, WIRE);
    });
}

nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>
RaftSqliteStorage::log_entries(nuraft::ulong first, nuraft::ulong end) {
    const std::scoped_lock LOCK(disk->mutex);
    auto                   result =
        nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>( );
    for (auto index = first; index < end; ++index) {
        const auto ENTRY = disk->entry(index);
        if (!ENTRY) {
            return nullptr;
        }
        result->push_back(decode_entry(*ENTRY));
    }
    return result;
}

nuraft::ptr<nuraft::log_entry> RaftSqliteStorage::entry_at(
    nuraft::ulong index) {
    const std::scoped_lock LOCK(disk->mutex);
    if (index == 0) {
        return nuraft::cs_new<nuraft::log_entry>(0, nuraft::buffer::alloc(0));
    }
    const auto ENTRY = disk->entry(index);
    return ENTRY ? decode_entry(*ENTRY) : nullptr;
}

nuraft::ulong RaftSqliteStorage::term_at(nuraft::ulong index) {
    const std::scoped_lock LOCK(disk->mutex);
    const auto             ENTRY = disk->entry(index);
    if (ENTRY) {
        return ENTRY->term( );
    }
    return index == disk->snapshot_index ? disk->snapshot_term : 0;
}

std::optional<RaftSqliteStorage::Checkpoint>
RaftSqliteStorage::read_checkpoint( ) const {
    const std::scoped_lock LOCK(disk->mutex);
    if (disk->snapshot_index == 0) {
        return std::nullopt;
    }
    auto descriptor = disk->read("snapshot-descriptor");
    auto data       = disk->read("snapshot-data");
    if (!descriptor || !data) {
        throw std::runtime_error("incomplete raft checkpoint");
    }
    return Checkpoint{.index      = disk->snapshot_index,
                      .term       = disk->snapshot_term,
                      .descriptor = std::move(*descriptor),
                      .data       = std::move(*data)};
}

void RaftSqliteStorage::save_checkpoint(const Checkpoint& checkpoint) {
    const std::scoped_lock LOCK(disk->mutex);
    if (checkpoint.index < disk->snapshot_index) {
        throw std::runtime_error("raft checkpoint moved backwards");
    }
    disk->transaction([&] { disk->persist(checkpoint); });
    disk->snapshot_index = checkpoint.index;
    disk->snapshot_term  = checkpoint.term;
}

void RaftSqliteStorage::stage_checkpoint(
    std::shared_ptr<const Checkpoint> checkpoint) {
    const std::scoped_lock LOCK(disk->mutex);
    disk->staged = std::move(checkpoint);
}

bool RaftSqliteStorage::compact(nuraft::ulong last) {
    const std::scoped_lock LOCK(disk->mutex);
    if (last < disk->floor) {
        return true;
    }
    const auto INCOMING =
        disk->staged && disk->staged->index == last ? disk->staged : nullptr;
    if (last > disk->snapshot_index && !INCOMING) {
        return false;
    }
    disk->transaction([&] {
        if (INCOMING) {
            const auto BOUNDARY = disk->entry(last);
            if (!BOUNDARY || BOUNDARY->term( ) != INCOMING->term) {
                disk->exec("DELETE FROM log");
            }
            disk->persist(*INCOMING);
        }
        Statement prune(disk->db.get( ), "DELETE FROM log WHERE idx<=?1");
        prune.index(1, last);
        static_cast<void>(prune.row( ));
        disk->write("log-floor", std::to_string(last + 1));
    });
    disk->floor = last + 1;
    if (INCOMING) {
        disk->snapshot_index = INCOMING->index;
        disk->snapshot_term  = INCOMING->term;
        disk->staged.reset( );
    }
    return true;
}

nuraft::ptr<nuraft::buffer> RaftSqliteStorage::pack(nuraft::ulong index,
                                                    nuraft::int32 count) {
    v1::StoredRaftPack     pack;
    const std::scoped_lock LOCK(disk->mutex);
    for (nuraft::int32 offset = 0; offset < count; ++offset) {
        const auto ENTRY =
            disk->entry(index + static_cast<nuraft::ulong>(offset));
        if (!ENTRY) {
            throw std::out_of_range("cannot pack a missing raft log entry");
        }
        *pack.add_entries( ) = *ENTRY;
    }
    return to_buffer(pack.SerializeAsString( ));
}

void RaftSqliteStorage::apply_pack(nuraft::ulong   index,
                                   nuraft::buffer& entries) {
    v1::StoredRaftPack pack;
    if (!std::in_range<int>(entries.size( )) ||
        !pack.ParseFromArray(entries.data_begin( ),
                             static_cast<int>(entries.size( )))) {
        throw std::runtime_error("invalid raft log pack");
    }
    if (pack.entries( ).empty( )) {
        return;
    }
    const std::scoped_lock LOCK(disk->mutex);
    disk->transaction([&] {
        disk->truncate(index);
        for (const auto& entry : pack.entries( )) {
            static_cast<void>(decode_entry(entry));
            disk->insert(index, entry);
            ++index;
        }
    });
}

}  // namespace patchbay::transport
