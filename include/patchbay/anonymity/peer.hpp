/*
 * run a mix peer over an application-owned datagram transport. retain an
 * independent, bounded queue and send clock for each allowed outbound
 * link so traffic on one link does not wake or starve another.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_ANONYMITY_PEER_HPP
#define PATCHBAY_ANONYMITY_PEER_HPP

#include <functional>
#include <memory>
#include <patchbay/anonymity/packet.hpp>

namespace patchbay::anonymity {

struct PeerOptions {
    MixOptions                queue;
    std::chrono::milliseconds send_interval;
    bool                      delivery;
};

/* the host serializes calls and supplies the same clock for all send links. */
class Peer {
public:
    Peer(KemKey key, std::span<const Hop> outbound, PeerOptions options,
         Clock::time_point now);
    Peer(const Peer&)            = delete;
    Peer& operator=(const Peer&) = delete;
    Peer(Peer&&)                 = delete;
    Peer& operator=(Peer&&)      = delete;
    ~Peer( );

    [[nodiscard]] std::optional<Payload> receive(const Cell&       cell,
                                                 Clock::time_point now,
                                                 std::uint64_t     wall_time);
    void poll(Clock::time_point now, std::uint64_t wall_time,
              const std::function<void(std::uint32_t, const Cell&)>& send);
    [[nodiscard]] std::optional<Clock::time_point> next_send( ) const;

private:
    struct Link;
    PacketReceiver                                 receiver;
    bool                                           delivery;
    std::map<std::uint32_t, std::unique_ptr<Link>> links;
};

}  // namespace patchbay::anonymity

#endif
