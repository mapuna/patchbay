/*
 * forward a terminal's encrypted byte stream to one configured gateway.
 * keep a fixed buffer in each direction, pass half-closes after flushing
 * their buffers, and close connections that stop making progress.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <iostream>

#include "chat_socket.hpp"

namespace patchbay::chat {
namespace {

constexpr auto        IDLE_LIMIT     = std::chrono::seconds(30);
constexpr std::size_t TRANSFER_BYTES = 16'384;

class Flow {
public:
    Flow(int input, int output) : input(input), output(output) {}

    [[nodiscard]] bool can_read( ) const { return reading && begin == end; }
    [[nodiscard]] bool can_write( ) const { return begin < end; }
    [[nodiscard]] bool finished( ) const { return !reading && !can_write( ); }

    [[nodiscard]] bool read(Clock::time_point& progress) {
        const auto SIZE = ::recv(input, data.data( ), data.size( ), 0);
        if (SIZE > 0) {
            begin    = 0;
            end      = static_cast<std::size_t>(SIZE);
            progress = Clock::now( );
        } else if (SIZE == 0) {
            reading = false;
            static_cast<void>(::shutdown(output, SHUT_WR));
        } else {
            return retryable( );
        }
        return true;
    }

    [[nodiscard]] bool write(Clock::time_point& progress) {
        const auto BYTES = std::span(data).subspan(begin, end - begin);
        const auto SIZE =
            ::send(output, BYTES.data( ), BYTES.size( ), MSG_NOSIGNAL);
        if (SIZE <= 0) {
            return SIZE < 0 && retryable( );
        }
        begin += static_cast<std::size_t>(SIZE);
        progress = Clock::now( );
        return true;
    }

private:
    [[nodiscard]] static bool retryable( ) {
        return errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK;
    }

    std::array<char, TRANSFER_BYTES> data{ };
    int                              input;
    int                              output;
    std::size_t                      begin   = 0;
    std::size_t                      end     = 0;
    bool                             reading = true;
};

[[nodiscard]] short requested(bool reading, bool writing) {
    constexpr unsigned int READ  = POLLIN;
    constexpr unsigned int WRITE = POLLOUT | POLLHUP;
    return static_cast<short>((reading ? READ : 0U) | (writing ? WRITE : 0U));
}

[[nodiscard]] bool signalled(const pollfd& fd, unsigned int flags) {
    return (static_cast<unsigned int>(fd.revents) & flags) != 0U;
}

void forward(int terminal, int gateway) {
    constexpr unsigned int READ  = POLLIN | POLLHUP;
    constexpr unsigned int WRITE = POLLOUT;
    constexpr unsigned int ERROR = POLLERR | POLLNVAL;
    Flow                   uplink(terminal, gateway);
    Flow                   downlink(gateway, terminal);
    auto                   progress = Clock::now( );
    while (Clock::now( ) - progress < IDLE_LIMIT &&
           (!uplink.finished( ) || !downlink.finished( ))) {
        const auto FROM_TERMINAL =
            requested(uplink.can_read( ), downlink.can_write( ));
        const auto FROM_GATEWAY =
            requested(downlink.can_read( ), uplink.can_write( ));
        std::array sockets{pollfd{.fd      = FROM_TERMINAL != 0 ? terminal : -1,
                                  .events  = FROM_TERMINAL,
                                  .revents = 0},
                           pollfd{.fd      = FROM_GATEWAY != 0 ? gateway : -1,
                                  .events  = FROM_GATEWAY,
                                  .revents = 0}};
        if (!sockets_ready(sockets, Clock::now( ) + IO_TIMEOUT)) {
            continue;
        }
        if (signalled(sockets.front( ), ERROR) ||
            signalled(sockets.back( ), ERROR) ||
            (uplink.can_write( ) && signalled(sockets.back( ), WRITE) &&
             !uplink.write(progress)) ||
            (downlink.can_write( ) && signalled(sockets.front( ), WRITE) &&
             !downlink.write(progress)) ||
            (uplink.can_read( ) && signalled(sockets.front( ), READ) &&
             !uplink.read(progress)) ||
            (downlink.can_read( ) && signalled(sockets.back( ), READ) &&
             !downlink.read(progress))) {
            return;
        }
    }
}

void run(std::span<char*> args) {
    constexpr std::size_t ARGUMENT_COUNT = 3;
    if (args.size( ) > ARGUMENT_COUNT &&
        std::string_view(args[1]) == "--peers") {
        constexpr std::size_t FIRST_DESTINATION = 4;
        if (args.size( ) <= FIRST_DESTINATION) {
            throw std::invalid_argument(
                "usage: chat-entry --peers LISTEN OPERATOR OPERATOR,ADDRESS "
                "[...]");
        }
        const std::string_view   OPERATOR(args[3]);
        std::vector<std::string> peers;
        for (const auto* specification : args.subspan(FIRST_DESTINATION)) {
            const std::string_view PEER(specification);
            const auto             COMMA = PEER.find(',');
            if (COMMA == std::string_view::npos ||
                !name_is_valid(PEER.substr(0, COMMA)) ||
                PEER.substr(0, COMMA) == OPERATOR || peers.size( ) >= 255) {
                throw std::invalid_argument("invalid or local peer operator");
            }
            const auto ADDRESS = PEER.substr(COMMA + 1);
            static_cast<void>(parse_tcp_endpoint(ADDRESS));
            if (std::ranges::find(peers, ADDRESS) != peers.end( )) {
                throw std::invalid_argument("duplicate peer route");
            }
            peers.emplace_back(ADDRESS);
        }
        serve(args[2], [&](Channel& terminal) {
            const int     FD      = terminal.native_handle( );
            unsigned char ordinal = 0;
            if (socket_ready(FD, POLLIN, Clock::now( ) + IO_TIMEOUT) &&
                ::recv(FD, &ordinal, sizeof(ordinal), 0) == sizeof(ordinal) &&
                ordinal < peers.size( )) {
                if (const auto PEER = dial(peers.at(ordinal))) {
                    forward(FD, PEER->native_handle( ));
                }
            }
        });
        return;
    }
    if (args.size( ) != ARGUMENT_COUNT) {
        throw std::invalid_argument("usage: chat-entry LISTEN GATEWAY");
    }
    const std::string_view GATEWAY(args[2]);
    static_cast<void>(parse_tcp_endpoint(GATEWAY));
    serve(args[1], [GATEWAY](Channel& terminal) {
        if (const auto BACKEND = dial(GATEWAY)) {
            forward(terminal.native_handle( ), BACKEND->native_handle( ));
        }
    });
}

}  // namespace
}  // namespace patchbay::chat

int main(int argc, char** argv) {
    try {
        patchbay::chat::run(std::span(argv, static_cast<std::size_t>(argc)));
    } catch (const std::exception& error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
