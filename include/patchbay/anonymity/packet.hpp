/*
 * define the fixed datagram and route API for the optional mix transport.
 * each recipient can open its own layer and forward only to a configured
 * peer. a receiver retains authenticated replay IDs until they expire.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_ANONYMITY_PACKET_HPP
#define PATCHBAY_ANONYMITY_PACKET_HPP

#include <map>
#include <memory>
#include <patchbay/anonymity/mixer.hpp>
#include <span>
#include <string>

struct evp_pkey_st;

namespace patchbay::anonymity {

inline constexpr std::size_t   PAYLOAD_BYTES = 4160;
inline constexpr std::size_t   MAX_HOPS      = 3;
inline constexpr std::uint32_t DELIVER       = 0;
inline constexpr std::uint32_t DROP          = UINT32_MAX;
using Payload = std::array<std::byte, PAYLOAD_BYTES>;
using KemKey  = std::shared_ptr<evp_pkey_st>;

struct Hop {
    std::uint32_t id;
    KemKey        key;
};

struct OpenedCell {
    std::uint32_t next;
    Cell          packet;
};

[[nodiscard]] KemKey        load_kem_key(const std::string& filename,
                                         bool               private_key);
[[nodiscard]] std::uint64_t unix_seconds( );
[[nodiscard]] Cell seal(std::span<const Hop> route, const Payload& payload,
                        bool cover, std::uint64_t now);

/* inspect next before reading the payload. only deliver cells have one. */
[[nodiscard]] Payload delivery_payload(const OpenedCell& cell);

/* the caller serializes access and supplies unix time in seconds. */
class PacketReceiver {
public:
    explicit PacketReceiver(KemKey      private_key,
                            std::size_t replay_capacity = 262144);

    [[nodiscard]] std::optional<OpenedCell> open(const Cell&   packet,
                                                 std::uint64_t now);

private:
    using ReplayId = std::array<std::byte, 32>;
    KemKey                                 key;
    std::size_t                            capacity;
    std::uint64_t                          last_time = 0;
    std::map<ReplayId, std::uint64_t>      replay;
    std::multimap<std::uint64_t, ReplayId> expiry;
};

}  // namespace patchbay::anonymity

#endif
