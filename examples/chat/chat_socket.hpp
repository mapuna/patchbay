/*
 * open the demo's linux tcp listeners and connections over ipv4 and ipv6.
 * bound connection waits, frame sizes and write times so a blocked viewer
 * occupies only its own worker. these sockets carry the application's
 * text protocol.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_SOCKET_HPP
#define PATCHBAY_EXAMPLE_CHAT_SOCKET_HPP

#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <future>
#include <memory>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chat_wire.hpp"

namespace patchbay::chat {

using Clock                                  = std::chrono::steady_clock;
inline constexpr auto        IO_TIMEOUT      = std::chrono::seconds(2);
inline constexpr auto        POLL_INTERVAL   = std::chrono::milliseconds(100);
inline constexpr std::size_t MAX_CONNECTIONS = 256;

class Socket {
public:
    explicit Socket(int descriptor) : fd(descriptor) {}
    Socket(const Socket&)            = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& other) noexcept : fd(std::exchange(other.fd, -1)) {}
    Socket& operator=(Socket&& other) noexcept = delete;
    ~Socket( ) {
        if (fd >= 0) {
            ::close(fd);
        }
    }
    [[nodiscard]] int get( ) const { return fd; }
    void              interrupt( ) const { ::shutdown(fd, SHUT_RDWR); }

private:
    int fd;
};

[[nodiscard]] inline bool sockets_ready(std::span<pollfd> items,
                                        Clock::time_point until) {
    for (;;) {
        using namespace std::chrono;
        const auto LEFT   = ceil<milliseconds>(until - Clock::now( ));
        const auto WAIT   = std::clamp(LEFT, milliseconds::zero( ),
                                       duration_cast<milliseconds>(IO_TIMEOUT));
        const auto RESULT = ::poll(items.data( ), items.size( ),
                                   static_cast<int>(WAIT.count( )));
        if (RESULT >= 0 || errno != EINTR || Clock::now( ) >= until) {
            return RESULT > 0;
        }
    }
}

[[nodiscard]] inline bool socket_ready(int fd, short events,
                                       Clock::time_point until) {
    pollfd item{.fd = fd, .events = events, .revents = 0};
    return sockets_ready(std::span{&item, 1}, until);
}

class Channel {
public:
    explicit Channel(Socket socket) : connection(std::move(socket)) {}
    [[nodiscard]] bool open( ) const { return !ended; }
    [[nodiscard]] int  native_handle( ) const { return connection.get( ); }
    void               interrupt( ) const { connection.interrupt( ); }

    /* a timeout preserves any partial line for the next read. */
    [[nodiscard]] std::optional<Frame> read(Clock::duration wait = IO_TIMEOUT) {
        const auto UNTIL = Clock::now( ) + wait;
        while (!ended) {
            const auto NEWLINE = pending.find('\n');
            if (NEWLINE != std::string::npos) {
                auto frame =
                    decode_frame(std::string_view(pending).substr(0, NEWLINE));
                pending.erase(0, NEWLINE + 1);
                ended = !frame;
                return frame;
            }
            if (pending.size( ) >= MAX_FRAME_BYTES) {
                ended = true;
                break;
            }
            if (!socket_ready(connection.get( ), POLLIN, UNTIL)) {
                break;
            }
            std::array<char, MAX_FRAME_BYTES> buffer{ };
            const auto                        READ =
                ::recv(connection.get( ), buffer.data( ), buffer.size( ), 0);
            if (READ > 0) {
                pending.append(buffer.data( ), static_cast<std::size_t>(READ));
            } else if (READ == 0 || (errno != EAGAIN && errno != EWOULDBLOCK &&
                                     errno != EINTR)) {
                ended = true;
            } else if (Clock::now( ) >= UNTIL) {
                break;
            }
        }
        return std::nullopt;
    }

    /* the caller serializes writes on this connection. */
    [[nodiscard]] bool write(std::string_view bytes) const {
        const auto UNTIL = Clock::now( ) + IO_TIMEOUT;
        while (!bytes.empty( ) && Clock::now( ) < UNTIL &&
               socket_ready(connection.get( ), POLLOUT, UNTIL)) {
            const auto SENT = ::send(connection.get( ), bytes.data( ),
                                     bytes.size( ), MSG_NOSIGNAL);
            if (SENT > 0) {
                bytes.remove_prefix(static_cast<std::size_t>(SENT));
            } else if (SENT == 0 || (errno != EAGAIN && errno != EWOULDBLOCK &&
                                     errno != EINTR)) {
                break;
            }
        }
        return bytes.empty( );
    }

    [[nodiscard]] bool write(
        std::initializer_list<std::string_view> fields) const {
        return write(encode_frame(fields));
    }

private:
    Socket      connection;
    std::string pending;
    bool        ended = false;
};

using Addresses = std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)>;

struct TcpEndpoint {
    std::string_view host;
    std::string_view port;
    bool             ipv6_literal;
};

/* ipv6 literals use brackets so the port separator is unambiguous. */
[[nodiscard]] inline TcpEndpoint parse_tcp_endpoint(std::string_view endpoint) {
    constexpr std::string_view EXPECTED  = "expected host:port or [ipv6]:port";
    const bool                 BRACKETED = endpoint.starts_with('[');
    const auto                 COLON     = endpoint.rfind(':');
    if (COLON == std::string_view::npos || COLON == 0 ||
        COLON + 1 == endpoint.size( )) {
        throw std::invalid_argument(std::string(EXPECTED));
    }
    const auto HOST = endpoint.substr(0, COLON);
    if (BRACKETED && HOST.ends_with(']') && HOST.size( ) > 2) {
        const auto LITERAL = HOST.substr(1, HOST.size( ) - 2);
        if (LITERAL.find(':') != std::string_view::npos &&
            LITERAL.find_first_of("[]") == std::string_view::npos) {
            return {.host         = LITERAL,
                    .port         = endpoint.substr(COLON + 1),
                    .ipv6_literal = true};
        }
    } else if (HOST.find_first_of(":[]") == std::string_view::npos) {
        return {.host         = HOST,
                .port         = endpoint.substr(COLON + 1),
                .ipv6_literal = false};
    }
    throw std::invalid_argument(std::string(EXPECTED));
}

[[nodiscard]] inline Addresses endpoint_addresses(std::string_view endpoint,
                                                  bool             local) {
    const auto        ENDPOINT = parse_tcp_endpoint(endpoint);
    const std::string HOST(ENDPOINT.host);
    const std::string PORT(ENDPOINT.port);
    addrinfo          hints{ };
    hints.ai_family   = ENDPOINT.ipv6_literal ? AF_INET6 : AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    constexpr unsigned int PASSIVE      = AI_PASSIVE;
    constexpr unsigned int NUMERIC_HOST = AI_NUMERICHOST;
    hints.ai_flags                      = static_cast<int>(
        (local ? PASSIVE : 0U) | (ENDPOINT.ipv6_literal ? NUMERIC_HOST : 0U));
    addrinfo*         addresses = nullptr;
    const char* const NODE = local && HOST == "*" ? nullptr : HOST.c_str( );
    if (::getaddrinfo(NODE, PORT.c_str( ), &hints, &addresses) != 0) {
        return {nullptr, &::freeaddrinfo};
    }
    return {addresses, &::freeaddrinfo};
}

[[nodiscard]] inline std::unique_ptr<Channel> dial(std::string_view endpoint) {
    const auto ADDRESSES = endpoint_addresses(endpoint, false);
    std::vector<const addrinfo*> candidates;
    for (const auto* address = ADDRESSES.get( ); address != nullptr;
         address             = address->ai_next) {
        candidates.push_back(address);
    }
    const auto UNTIL = Clock::now( ) + IO_TIMEOUT;
    for (std::size_t index = 0; index < candidates.size( ); ++index) {
        const auto NOW = Clock::now( );
        if (NOW >= UNTIL) {
            break;
        }
        // leave time for other resolved addresses when a connect stalls.
        const auto  LEFT = static_cast<Clock::rep>(candidates.size( ) - index);
        const auto  DEADLINE = NOW + (UNTIL - NOW) / LEFT;
        const auto* address  = candidates[index];
        Socket      socket(::socket(address->ai_family,
                                    SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
        if (socket.get( ) < 0) {
            continue;
        }
        const auto CONNECTED =
            ::connect(socket.get( ), address->ai_addr, address->ai_addrlen);
        if (CONNECTED == 0) {
            return std::make_unique<Channel>(std::move(socket));
        }
        if (errno == EINPROGRESS &&
            socket_ready(socket.get( ), POLLOUT, DEADLINE)) {
            int       error = 0;
            socklen_t bytes = sizeof(error);
            if (::getsockopt(socket.get( ), SOL_SOCKET, SO_ERROR, &error,
                             &bytes) == 0 &&
                error == 0) {
                return std::make_unique<Channel>(std::move(socket));
            }
        }
    }
    return nullptr;
}

[[nodiscard]] inline std::vector<Socket> listen(std::string_view endpoint) {
    const auto          ADDRESSES = endpoint_addresses(endpoint, true);
    std::vector<Socket> listeners;
    for (const auto* address = ADDRESSES.get( ); address != nullptr;
         address             = address->ai_next) {
        Socket        socket(::socket(address->ai_family,
                                      SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
        constexpr int ENABLED = 1;
        if (socket.get( ) < 0 ||
            ::setsockopt(socket.get( ), SOL_SOCKET, SO_REUSEADDR, &ENABLED,
                         sizeof(ENABLED)) != 0) {
            continue;
        }
        // keep ipv6 sockets separate from any ipv4 listeners for the same port.
        if (address->ai_family == AF_INET6 &&
            ::setsockopt(socket.get( ), IPPROTO_IPV6, IPV6_V6ONLY, &ENABLED,
                         sizeof(ENABLED)) != 0) {
            continue;
        }
        if (::bind(socket.get( ), address->ai_addr, address->ai_addrlen) == 0 &&
            ::listen(socket.get( ), SOMAXCONN) == 0) {
            listeners.push_back(std::move(socket));
        }
    }
    if (listeners.empty( )) {
        throw std::runtime_error("could not listen at " +
                                 std::string(endpoint));
    }
    return listeners;
}

/* each session owns its socket until it completes. finished jobs are joined. */
template <typename Handler>
void serve(const std::vector<Socket>& listeners, const Handler& handle,
           const std::stop_token& stop) {
    std::vector<pollfd> poll_items;
    poll_items.reserve(listeners.size( ));
    for (const auto& listener : listeners) {
        poll_items.push_back(
            {.fd = listener.get( ), .events = POLLIN, .revents = 0});
    }
    const auto HANDLE_CONNECTION = [&handle](Socket socket) {
        Channel peer(std::move(socket));
        handle(peer);
    };
    std::vector<std::future<void>> jobs;
    while (!stop.stop_requested( )) {
        constexpr auto READY = std::chrono::seconds(0);
        std::erase_if(jobs, [READY](const auto& job) {
            return job.wait_for(READY) == std::future_status::ready;
        });
        if (!sockets_ready(poll_items, Clock::now( ) + POLL_INTERVAL)) {
            continue;
        }
        for (const auto& item : poll_items) {
            constexpr unsigned int READABLE = POLLIN;
            if ((static_cast<unsigned int>(item.revents) & READABLE) == 0U) {
                continue;
            }
            Socket accepted(::accept4(item.fd, nullptr, nullptr,
                                      SOCK_CLOEXEC | SOCK_NONBLOCK));
            if (accepted.get( ) >= 0 && jobs.size( ) < MAX_CONNECTIONS) {
                jobs.push_back(std::async(std::launch::async, HANDLE_CONNECTION,
                                          std::move(accepted)));
            }
        }
    }
}

template <typename Handler>
void serve(std::string_view endpoint, const Handler& handle) {
    serve(listen(endpoint), handle, std::stop_token{ });
}

}  // namespace patchbay::chat

#endif
