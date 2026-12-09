/*
 * verify mix timing and the complete encrypted route, including replay,
 * tamper and expiry checks. run the forwarding peers on a test clock.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <openssl/evp.h>

#include <cmath>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <patchbay/anonymity/peer.hpp>
#include <source_location>
#include <stdexcept>

#include "timing.hpp"

namespace {

using namespace patchbay::anonymity;
using namespace std::chrono_literals;

void check(bool                 ok,
           std::source_location location = std::source_location::current( )) {
    if (!ok) {
        std::cerr << location.file_name( ) << ':' << location.line( )
                  << ": anonymity scheduling check failed\n";
        std::abort( );
    }
}

template <typename Constructor>
void reject_options(const Constructor& construct) {
    try {
        construct( );
    } catch (const std::invalid_argument&) {
        return;
    }
    check(false);
}

void check_sampling( ) {
    constexpr auto NOW  = Clock::time_point{ };
    constexpr auto MEAN = 100ms;
    constexpr auto LOW  = std::uint64_t{0};
    constexpr auto HIGH = std::numeric_limits<std::uint64_t>::max( );
    const auto     SLOW = detail::sample_delay(MEAN, LOW);
    const auto     FAST = detail::sample_delay(MEAN, HIGH);
    check(FAST > Clock::duration::zero( ));
    check(SLOW > 3s && SLOW < 4s);
    check(detail::after(NOW + 1ms, FAST) < detail::after(NOW, SLOW));
    check(!detail::after(Clock::time_point::max( ), FAST));

    constexpr std::uint64_t SAMPLES              = 100'000;
    constexpr auto          STEP                 = HIGH / SAMPLES;
    const double            EXPECTED_WITHIN_MEAN = 1.0 - std::exp(-1.0);
    constexpr double        TOLERANCE            = 1.0 / SAMPLES;
    std::uint64_t           within_mean          = 0;
    // integrate the sampler across evenly spaced inputs to avoid sampling
    // noise.
    for (std::uint64_t index = 0; index < SAMPLES; ++index) {
        const auto BIN_CENTER = index * STEP + STEP / 2;
        if (detail::sample_delay(MEAN, BIN_CENTER) <= MEAN) {
            ++within_mean;
        }
    }
    const auto FRACTION = static_cast<double>(within_mean) / SAMPLES;
    check(std::abs(FRACTION - EXPECTED_WITHIN_MEAN) < TOLERANCE);
}

void check_queue( ) {
    constexpr std::uint32_t CAPACITY = 16;
    constexpr auto          NOW      = Clock::time_point{ };
    MixQueue                queue({.capacity = CAPACITY, .mean_delay = 100ms});
    check(!queue.next_deadline( ));
    check(!queue.pop_ready(NOW));
    for (std::uint32_t hop = 0; hop < CAPACITY; ++hop) {
        OutboundCell cell{.next_hop = hop, .bytes = {}};
        cell.bytes.back( ) = static_cast<std::byte>(hop);
        check(queue.enqueue(cell, NOW) == MixAdmission::QUEUED);
    }
    const OutboundCell EXTRA{.next_hop = CAPACITY, .bytes = {}};
    check(queue.enqueue(EXTRA, NOW) == MixAdmission::FULL);
    check(queue.size( ) == CAPACITY);
    check(!queue.pop_ready(NOW));

    std::array<bool, CAPACITY> seen{ };
    auto                       deadline = NOW;
    while (const auto NEXT = queue.next_deadline( )) {
        check(*NEXT >= deadline);
        deadline        = *NEXT;
        const auto CELL = queue.pop_ready(deadline);
        if (!CELL) {
            throw std::runtime_error("mix queue missed a ready cell");
        }
        check(!seen.at(CELL->next_hop));
        check(CELL->bytes.back( ) == static_cast<std::byte>(CELL->next_hop));
        seen.at(CELL->next_hop) = true;
    }
    for (const bool RECEIVED : seen) {
        check(RECEIVED);
    }
    check(queue.size( ) == 0);
    check(queue.enqueue(EXTRA, Clock::time_point::max( )) ==
          MixAdmission::NO_DEADLINE);
    check(queue.enqueue(EXTRA, deadline) == MixAdmission::QUEUED);
    const auto CELL = queue.pop_ready(Clock::time_point::max( ));
    check(CELL && CELL->next_hop == CAPACITY);
}

void check_pacer( ) {
    constexpr auto NOW = Clock::time_point{ };
    SendPacer      pacer(100ms, NOW);
    const auto     FIRST = pacer.next_deadline( );
    if (!FIRST) {
        throw std::runtime_error("send pacer had no initial deadline");
    }
    check(*FIRST > NOW);
    check(!pacer.take(NOW));
    const auto LATE = *FIRST + 1h;
    check(pacer.take(LATE));
    check(pacer.next_deadline( ) > LATE);
    check(!pacer.take(LATE));
    check(pacer.take(Clock::time_point::max( )));
    check(!pacer.next_deadline( ));
    check(!pacer.take(Clock::time_point::max( )));
}

[[nodiscard]] KemKey generate_kem_key( ) {
    const std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> CTX(
        EVP_PKEY_CTX_new_from_name(nullptr, "ML-KEM-768", nullptr),
        EVP_PKEY_CTX_free);
    EVP_PKEY* raw = nullptr;
    if (!CTX || EVP_PKEY_keygen_init(CTX.get( )) != 1 ||
        EVP_PKEY_generate(CTX.get( ), &raw) != 1) {
        throw std::runtime_error("could not generate route fixture key");
    }
    return KemKey(raw, EVP_PKEY_free);
}

void check_packets( ) {
    constexpr std::uint64_t NOW = 1'000;
    const std::array        ROUTE{Hop{.id = 2, .key = generate_kem_key( )},
                           Hop{.id = 3, .key = generate_kem_key( )},
                           Hop{.id = 1, .key = generate_kem_key( )}};
    PacketReceiver          first(ROUTE.front( ).key, 1);
    PacketReceiver          middle(ROUTE.at(1).key);
    PacketReceiver          gateway(ROUTE.back( ).key);
    Payload                 payload{ };
    payload.front( )    = std::byte{0x42};
    payload.back( )     = std::byte{0xff};
    const auto ORIGINAL = seal(ROUTE, payload, false, NOW);
    check(!gateway.open(ORIGINAL, NOW));
    auto torn = ORIGINAL;
    torn.at(1200) ^= std::byte{1};
    check(!first.open(torn, NOW));
    const auto IN_MIDDLE = first.open(ORIGINAL, NOW);
    if (!IN_MIDDLE) {
        throw std::runtime_error("entry packet did not authenticate");
    }
    check(IN_MIDDLE->next == ROUTE.at(1).id && IN_MIDDLE->packet != ORIGINAL);
    torn = ORIGINAL;
    torn.back( ) ^= std::byte{1};
    check(!first.open(torn, NOW));
    const auto IN_GATEWAY = middle.open(IN_MIDDLE->packet, NOW);
    if (!IN_GATEWAY) {
        throw std::runtime_error("middle packet did not authenticate");
    }
    check(IN_GATEWAY->next == ROUTE.back( ).id &&
          IN_GATEWAY->packet != IN_MIDDLE->packet);
    const auto DELIVERED = gateway.open(IN_GATEWAY->packet, NOW);
    check(DELIVERED && DELIVERED->next == DELIVER &&
          delivery_payload(*DELIVERED) == payload);
    check(!gateway.open(IN_GATEWAY->packet, NOW));
    check(!first.open(seal(ROUTE, payload, false, NOW), NOW));
    check(!first.open(ORIGINAL, NOW + 61));
    check(!first.open(ORIGINAL, NOW));
    const auto COVER = seal(std::span(&ROUTE.back( ), 1), payload, true, NOW);
    const auto OPEN  = gateway.open(COVER, NOW);
    check(OPEN && OPEN->next == DROP);
}

void check_forwarding( ) {
    const std::array        ROUTE{Hop{.id = 2, .key = generate_kem_key( )},
                           Hop{.id = 1, .key = generate_kem_key( )}};
    constexpr auto          NOW  = Clock::time_point{ };
    constexpr auto          LATE = NOW + 1h;
    constexpr std::uint64_t WALL = 1'000;
    constexpr MixOptions    QUEUE{.capacity = 2, .mean_delay = 1ms};
    Peer    sender(ROUTE.front( ).key, std::span(&ROUTE.back( ), 1),
                   {.queue = QUEUE, .send_interval = 1ms, .delivery = false}, NOW);
    Peer    receiver(ROUTE.back( ).key, { },
                     {.queue = QUEUE, .send_interval = 1ms, .delivery = true},
                     NOW);
    Payload payload{ };
    payload.front( ) = std::byte{42};
    check(!sender.receive(seal(ROUTE, payload, false, WALL), NOW, WALL));
    unsigned int count = 0;
    sender.poll(LATE, WALL, [&](auto hop, const auto& packet) {
        ++count;
        check(hop == ROUTE.back( ).id);
        check(receiver.receive(packet, LATE, WALL) == payload);
    });
    check(count == 1);
    sender.poll(LATE + 1h, WALL, [&](auto, const auto& packet) {
        ++count;
        check(!receiver.receive(packet, LATE + 1h, WALL));
    });
    check(count == 2);
}

}  // namespace

int main( ) {
    reject_options(
        [] { const MixQueue QUEUE({.capacity = 0, .mean_delay = 1ms}); });
    reject_options([] { const SendPacer PACER(0ms, Clock::time_point{ }); });
    reject_options([] { const SendPacer PACER(25h, Clock::time_point{ }); });
    check_sampling( );
    check_queue( );
    check_pacer( );
    check_packets( );
    check_forwarding( );
}
