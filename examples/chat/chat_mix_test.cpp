/*
 * verify that small wire datagrams survive reordering and duplicate delivery.
 * reject invalid segment positions and incomplete transfers past the timeout.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <cstdlib>

#include "chat_mix_links.hpp"

namespace patchbay::chat::mix {
namespace {

[[nodiscard]] Segment segment_at(std::size_t index) {
    Segment segment{ };
    segment.front( ) = static_cast<std::byte>(index);
    std::ranges::fill(std::span(segment).subspan<SEGMENT_HEADER>( ),
                      static_cast<std::byte>(index));
    return segment;
}

[[nodiscard]] bool reassembles( ) {
    constexpr Clock::time_point NOW{ };
    Reassembly                  reassembly;
    if (reassembly.receive(segment_at(SEGMENTS), NOW)) {
        return false;
    }
    for (auto index = SEGMENTS - 1; index != 0; --index) {
        const auto SEGMENT = segment_at(index);
        if (reassembly.receive(SEGMENT, NOW) ||
            reassembly.receive(SEGMENT, NOW)) {
            return false;
        }
    }
    const auto CELL = reassembly.receive(segment_at(0), NOW);
    if (!CELL) {
        return false;
    }
    const auto BYTES = std::span(*CELL);
    for (std::size_t index = 0; index < SEGMENTS; ++index) {
        const auto BLOCK = BYTES.subspan(index * SEGMENT_BYTES, SEGMENT_BYTES);
        if (!std::ranges::all_of(BLOCK, [index](std::byte byte) {
                return byte == static_cast<std::byte>(index);
            })) {
            return false;
        }
    }
    return true;
}

[[nodiscard]] bool expires( ) {
    constexpr Clock::time_point NOW{ };
    constexpr auto              LATE = NOW + std::chrono::seconds(3);
    Reassembly                  reassembly;
    if (reassembly.receive(segment_at(0), NOW)) {
        return false;
    }
    for (std::size_t index = 1; index < SEGMENTS; ++index) {
        if (reassembly.receive(segment_at(index), LATE)) {
            return false;
        }
    }
    return reassembly.receive(segment_at(0), LATE).has_value( );
}

}  // namespace
}  // namespace patchbay::chat::mix

int main( ) {
    return patchbay::chat::mix::reassembles( ) &&
                   patchbay::chat::mix::expires( )
               ? EXIT_SUCCESS
               : EXIT_FAILURE;
}
