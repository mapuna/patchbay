/*
 * open the demo's linux tcp listeners and connections. bound connection
 * waits, frame sizes and write times so a blocked viewer occupies only
 * its own worker. these sockets carry the application's text protocol.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_SOCKET_HPP
#define PATCHBAY_EXAMPLE_CHAT_SOCKET_HPP

#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <future>
#include <memory>
#include <stop_token>
#include <string>
#include <utility>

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

[[nodiscard]] inline bool socket_ready(int fd, short events,
                                       Clock::time_point until) {
    pollfd item{.fd = fd, .events = events, .revents = 0};
    for (;;) {
        using namespace std::chrono;
        const auto LEFT   = ceil<milliseconds>(until - Clock::now( ));
        const auto WAIT   = std::clamp(LEFT, milliseconds::zero( ),
                                       duration_cast<milliseconds>(IO_TIMEOUT));
        const auto RESULT = ::poll(&item, 1, static_cast<int>(WAIT.count( )));
        if (RESULT >= 0 || errno != EINTR || Clock::now( ) >= until) {
            return RESULT > 0;
        }
    }
}

class Channel {
public:
    explicit Channel(Socket socket) : connection(std::move(socket)) {}
    [[nodiscard]] bool open( ) const { return !ended; }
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

[[nodiscard]] inline Addresses endpoint_addresses(std::string_view endpoint,
                                                  bool             local) {
    const auto COLON = endpoint.rfind(':');
    if (COLON == std::string_view::npos || COLON == 0 ||
        COLON + 1 == endpoint.size( )) {
        throw std::invalid_argument("expected IPv4 host:port");
    }
    const std::string HOST(endpoint.substr(0, COLON));
    const std::string PORT(endpoint.substr(COLON + 1));
    addrinfo          hints{ };
    hints.ai_family     = AF_INET;
    hints.ai_socktype   = SOCK_STREAM;
    hints.ai_flags      = local ? AI_PASSIVE : 0;
    addrinfo* addresses = nullptr;
    if (::getaddrinfo(HOST.c_str( ), PORT.c_str( ), &hints, &addresses) != 0) {
        return {nullptr, &::freeaddrinfo};
    }
    return {addresses, &::freeaddrinfo};
}

[[nodiscard]] inline std::unique_ptr<Channel> dial(std::string_view endpoint) {
    const auto ADDRESSES = endpoint_addresses(endpoint, false);
    const auto UNTIL     = Clock::now( ) + IO_TIMEOUT;
    for (const auto* address = ADDRESSES.get( ); address != nullptr;
         address             = address->ai_next) {
        Socket socket(::socket(address->ai_family,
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
            socket_ready(socket.get( ), POLLOUT, UNTIL)) {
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

[[nodiscard]] inline Socket listen(std::string_view endpoint) {
    const auto ADDRESSES = endpoint_addresses(endpoint, true);
    for (const auto* address = ADDRESSES.get( ); address != nullptr;
         address             = address->ai_next) {
        Socket        socket(::socket(address->ai_family,
                                      SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
        constexpr int REUSE = 1;
        if (socket.get( ) >= 0 &&
            ::setsockopt(socket.get( ), SOL_SOCKET, SO_REUSEADDR, &REUSE,
                         sizeof(REUSE)) == 0 &&
            ::bind(socket.get( ), address->ai_addr, address->ai_addrlen) == 0 &&
            ::listen(socket.get( ), SOMAXCONN) == 0) {
            return socket;
        }
    }
    throw std::runtime_error("could not listen at " + std::string(endpoint));
}

/* each session owns its socket until it completes. finished jobs are joined. */
template <typename Handler>
void serve(std::string_view endpoint, const Handler& handle) {
    const auto                     LISTENER = listen(endpoint);
    std::vector<std::future<void>> jobs;
    for (;;) {
        constexpr auto READY = std::chrono::seconds(0);
        std::erase_if(jobs, [READY](const auto& job) {
            return job.wait_for(READY) == std::future_status::ready;
        });
        if (!socket_ready(LISTENER.get( ), POLLIN,
                          Clock::now( ) + POLL_INTERVAL)) {
            continue;
        }
        Socket accepted(::accept4(LISTENER.get( ), nullptr, nullptr,
                                  SOCK_CLOEXEC | SOCK_NONBLOCK));
        if (accepted.get( ) >= 0 && jobs.size( ) < MAX_CONNECTIONS) {
            jobs.push_back(
                std::async(std::launch::async,
                           [&handle, socket = std::move(accepted)]( ) mutable {
                               Channel peer(std::move(socket));
                               handle(peer);
                           }));
        }
    }
}

}  // namespace patchbay::chat

#endif
