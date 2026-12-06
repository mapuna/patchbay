/*
 * encode raft entry metadata and payload for transport and durable storage.
 * carry the timestamp and checksum alongside the term and entry type so a
 * replica reconstructs the same entry across a restart or a remote append.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_RAFT_ENTRY_WIRE_HPP
#define PATCHBAY_TRANSPORT_RAFT_ENTRY_WIRE_HPP

#include <bit>
#include <cstring>
#include <libnuraft/log_entry.hxx>
#include <stdexcept>
#include <string_view>

#include "peer_control.pb.h"

namespace patchbay::transport::detail {

[[nodiscard]] inline std::string_view bytes(nuraft::buffer& buffer) {
    return {std::bit_cast<const char*>(buffer.data_begin( )), buffer.size( )};
}

[[nodiscard]] inline nuraft::ptr<nuraft::buffer> to_buffer(
    std::string_view value) {
    auto result = nuraft::buffer::alloc(value.size( ));
    if (!value.empty( )) {
        std::memcpy(result->data_begin( ), value.data( ), value.size( ));
    }
    return result;
}

[[nodiscard]] inline v1::StoredRaftEntry encode_entry(
    const nuraft::log_entry& entry) {
    v1::StoredRaftEntry wire;
    wire.set_term(entry.get_term( ));
    wire.set_kind(entry.get_val_type( ));
    wire.set_timestamp(entry.get_timestamp( ));
    if (const auto BUFFER = entry.get_buf_ptr( )) {
        wire.set_contents(bytes(*BUFFER));
    }
    if (entry.has_crc32( )) {
        wire.set_checksum(entry.get_crc32( ));
    }
    return wire;
}

[[nodiscard]] inline nuraft::ptr<nuraft::log_entry> decode_entry(
    const v1::StoredRaftEntry& wire) {
    switch (wire.kind( )) {
        case nuraft::app_log:
        case nuraft::conf:
        case nuraft::cluster_server:
        case nuraft::log_pack:
        case nuraft::snp_sync_req:
        case nuraft::custom:
            return nuraft::cs_new<nuraft::log_entry>(
                wire.term( ),
                wire.has_contents( ) ? to_buffer(wire.contents( )) : nullptr,
                static_cast<nuraft::log_val_type>(wire.kind( )),
                wire.timestamp( ), wire.has_checksum( ), wire.checksum( ),
                false);
        default:
            throw std::runtime_error("unknown stored raft log type");
    }
}

}  // namespace patchbay::transport::detail

#endif
