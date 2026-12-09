/*
 * provision one-use private chat invitations outside the cluster. allocate
 * independent device, pair, and room keys and give each device only the
 * material for its own conversations. consume invitations before use.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_PRIVATE_INVITE_HPP
#define PATCHBAY_EXAMPLE_CHAT_PRIVATE_INVITE_HPP

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>

#include <filesystem>

#include "chat_group_ratchet.hpp"
#include "chat_socket.hpp"

namespace patchbay::chat::private_chat {

using namespace ratchet;

inline constexpr unsigned int MAX_MEMBERS = 16;
inline constexpr unsigned int MAX_ROOMS   = 16;
using Source                              = std::array<unsigned char, 16>;
inline constexpr std::array<unsigned char, 8> INVITE_VERSION{
    'P', 'B', 'C', 'H', 'A', 'T', '0', '2'};

[[nodiscard]] inline Key random_key( ) {
    initialize( );
    Key key;
    randombytes_buf(key.view( ).data( ), KEY_BYTES);
    return key;
}

template <typename Result>
[[nodiscard]] Result random_public( ) {
    initialize( );
    Result result{ };
    randombytes_buf(result.data( ), result.size( ));
    return result;
}

[[nodiscard]] inline std::string hex(Bytes bytes) {
    std::string text(bytes.size( ) * 2 + 1, '\0');
    sodium_bin2hex(text.data( ), text.size( ), bytes.data( ), bytes.size( ));
    text.pop_back( );
    return text;
}

struct Contact {
    unsigned int member;
    Key          outer;
    Session      session;
};

struct RoomMember {
    unsigned int  member;
    GroupReceiver receiver;
};

struct Room {
    unsigned int            number;
    Key                     outer;
    GroupSender             sender;
    std::vector<RoomMember> members;
};

struct Invite {
    unsigned int             self = 0;
    std::vector<std::string> sources;
    std::vector<Contact>     contacts;
    std::vector<Room>        rooms;
};

class InviteFile {
public:
    InviteFile(const std::filesystem::path& path, unsigned int flags)
        // posix open takes a third argument when called with o_creat.
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
        : file(::open(path.c_str( ),
                      static_cast<int>(flags | O_CLOEXEC | O_NOFOLLOW),
                      S_IRUSR | S_IWUSR)) {
        if (file.get( ) < 0) {
            throw std::runtime_error("could not open private invitation");
        }
    }

    void claim(const std::filesystem::path& path) const {
        struct stat      info {};
        struct stat      named {};
        constexpr mode_t OTHER_ACCESS = S_IRWXG | S_IRWXO;
        if (::flock(file.get( ), LOCK_EX | LOCK_NB) != 0 ||
            ::fstat(file.get( ), &info) != 0 || !S_ISREG(info.st_mode) ||
            info.st_uid != ::geteuid( ) ||
            (info.st_mode & OTHER_ACCESS) != 0U || info.st_nlink != 1 ||
            ::lstat(path.c_str( ), &named) != 0 ||
            info.st_dev != named.st_dev || info.st_ino != named.st_ino ||
            ::unlink(path.c_str( )) != 0) {
            throw std::runtime_error(
                "could not consume owner-only private invitation");
        }
    }

    void write(Bytes bytes) const {
        while (!bytes.empty( )) {
            const auto WRITTEN =
                ::write(file.get( ), bytes.data( ), bytes.size( ));
            if (WRITTEN < 0 && errno == EINTR) {
                continue;
            }
            if (WRITTEN <= 0) {
                throw std::runtime_error("could not write private invitation");
            }
            bytes = bytes.subspan(static_cast<std::size_t>(WRITTEN));
        }
    }

    void write_byte(unsigned int byte) const {
        const std::array BYTES{static_cast<unsigned char>(byte)};
        write(BYTES);
    }

    void read(std::span<unsigned char> bytes) const {
        while (!bytes.empty( )) {
            const auto READ = ::read(file.get( ), bytes.data( ), bytes.size( ));
            if (READ < 0 && errno == EINTR) {
                continue;
            }
            if (READ <= 0) {
                throw std::runtime_error("truncated private invitation");
            }
            bytes = bytes.subspan(static_cast<std::size_t>(READ));
        }
    }

    template <typename Result>
    [[nodiscard]] Result read_public( ) const {
        Result result{ };
        read(result);
        return result;
    }

    [[nodiscard]] unsigned int read_byte( ) const {
        return read_public<std::array<unsigned char, 1>>( ).front( );
    }

    [[nodiscard]] Key read_key( ) const {
        Key key;
        read(key.view( ));
        return key;
    }

private:
    Socket file;
};

inline void provision(const std::filesystem::path&                  directory,
                      unsigned int                                  count,
                      const std::vector<std::vector<unsigned int>>& rooms,
                      bool write_gateway_roster = false) {
    if (count < 2 || count > MAX_MEMBERS || rooms.size( ) > MAX_ROOMS) {
        throw std::invalid_argument(
            "private chat requires 2 to 16 devices and up to 16 rooms");
    }
    for (const auto& room : rooms) {
        if (room.size( ) < 2 || room.size( ) > count ||
            !std::ranges::is_sorted(room) ||
            std::ranges::adjacent_find(room) != room.end( ) ||
            room.back( ) >= count) {
            throw std::invalid_argument(
                "room members must be distinct device numbers");
        }
    }
    if (!std::filesystem::create_directory(directory)) {
        throw std::invalid_argument("invitation directory must be new");
    }
    std::vector<InviteFile> files;
    std::vector<Source>     sources;
    for (unsigned int member = 0; member < count; ++member) {
        files.emplace_back(directory / (std::to_string(member + 1) + ".invite"),
                           O_WRONLY | O_CREAT | O_EXCL);
        sources.push_back(random_public<Source>( ));
    }
    for (unsigned int member = 0; member < count; ++member) {
        const auto& file = files.at(member);
        file.write(INVITE_VERSION);
        file.write_byte(count);
        file.write_byte(member);
        for (const auto& source : sources) {
            file.write(source);
        }
    }
    // lexicographic pair order also gives each file its ascending peer order.
    for (unsigned int first = 0; first < count; ++first) {
        for (auto second = first + 1; second < count; ++second) {
            const auto BOOTSTRAP = random_key( );
            const auto OUTER     = random_key( );
            const auto CONTEXT   = random_public<Context>( );
            const auto RESPONSE  = generate_kem( );
            for (const auto MEMBER : {first, second}) {
                const auto& file = files.at(MEMBER);
                file.write(BOOTSTRAP.view( ));
                file.write(OUTER.view( ));
                file.write(CONTEXT);
                if (MEMBER == first) {
                    file.write(RESPONSE.public_key);
                } else {
                    file.write(RESPONSE.private_key.view( ));
                }
            }
        }
    }
    for (unsigned int member = 0; member < count; ++member) {
        const auto MEMBERSHIPS =
            std::ranges::count_if(rooms, [member](const auto& room) {
                return std::ranges::binary_search(room, member);
            });
        files.at(member).write_byte(static_cast<unsigned int>(MEMBERSHIPS));
    }
    for (std::size_t index = 0; index < rooms.size( ); ++index) {
        const auto& members = rooms.at(index);
        const auto  CONTEXT = random_public<Context>( );
        const auto  OUTER   = random_key( );
        for (const auto MEMBER : members) {
            const auto& file = files.at(MEMBER);
            file.write_byte(static_cast<unsigned int>(index + 1));
            file.write(CONTEXT);
            file.write(OUTER.view( ));
            file.write_byte(static_cast<unsigned int>(members.size( )));
        }
        for (const auto SENDER : members) {
            const auto CHAIN   = random_key( );
            const auto SIGNING = generate_signing_pair( );
            for (const auto MEMBER : members) {
                const auto& file = files.at(MEMBER);
                file.write_byte(SENDER);
                file.write(CHAIN.view( ));
                if (MEMBER == SENDER) {
                    file.write(SIGNING.private_key.view( ));
                } else {
                    file.write(SIGNING.public_key);
                }
            }
        }
    }
    if (write_gateway_roster) {
        const InviteFile ROSTER(directory / "gateway.roster",
                                O_WRONLY | O_CREAT | O_EXCL);
        for (const auto& source : sources) {
            const auto                 ALIAS = hex(source);
            std::vector<unsigned char> line(ALIAS.begin( ), ALIAS.end( ));
            line.push_back('\n');
            ROSTER.write(line);
        }
    }
}

[[nodiscard]] inline Invite load_invite(const std::filesystem::path& path) {
    const InviteFile FILE(path, O_RDONLY);
    FILE.claim(path);
    if (FILE.read_public<
            std::array<unsigned char, INVITE_VERSION.size( )>>( ) !=
        INVITE_VERSION) {
        throw std::invalid_argument("unknown private invitation version");
    }
    const auto COUNT = FILE.read_byte( );
    Invite     invite;
    invite.self = FILE.read_byte( );
    if (COUNT < 2 || COUNT > MAX_MEMBERS || invite.self >= COUNT) {
        throw std::invalid_argument("invalid private invitation device list");
    }
    for (unsigned int member = 0; member < COUNT; ++member) {
        auto source = hex(FILE.read_public<Source>( ));
        if (std::ranges::find(invite.sources, source) !=
            invite.sources.end( )) {
            throw std::invalid_argument("duplicate private source");
        }
        invite.sources.push_back(std::move(source));
    }
    for (unsigned int member = 0; member < COUNT; ++member) {
        if (member == invite.self) {
            continue;
        }
        auto       bootstrap = FILE.read_key( );
        auto       outer     = FILE.read_key( );
        const auto CONTEXT   = FILE.read_public<Context>( );
        auto       session   = [&] {
            if (invite.self < member) {
                return Session(std::move(bootstrap),
                                       FILE.read_public<KemPublicKey>( ), CONTEXT);
            }
            KemSeed seed;
            FILE.read(seed.view( ));
            return Session(std::move(bootstrap), std::move(seed), CONTEXT);
        }( );
        invite.contacts.push_back({.member  = member,
                                   .outer   = std::move(outer),
                                   .session = std::move(session)});
    }
    const auto ROOM_COUNT = FILE.read_byte( );
    if (ROOM_COUNT > MAX_ROOMS) {
        throw std::invalid_argument("too many private rooms");
    }
    for (unsigned int index = 0; index < ROOM_COUNT; ++index) {
        const auto NUMBER  = FILE.read_byte( );
        const auto CONTEXT = FILE.read_public<Context>( );
        auto       outer   = FILE.read_key( );
        const auto MEMBERS = FILE.read_byte( );
        if (NUMBER == 0 || NUMBER > MAX_ROOMS || MEMBERS < 2 ||
            MEMBERS > COUNT ||
            (!invite.rooms.empty( ) && invite.rooms.back( ).number >= NUMBER)) {
            throw std::invalid_argument("invalid private room list");
        }
        std::optional<GroupSender>  sender;
        std::vector<RoomMember>     receivers;
        std::optional<unsigned int> previous;
        for (unsigned int entry = 0; entry < MEMBERS; ++entry) {
            const auto MEMBER = FILE.read_byte( );
            if (MEMBER >= COUNT || (previous && MEMBER <= *previous)) {
                throw std::invalid_argument("invalid private room member");
            }
            previous   = MEMBER;
            auto chain = FILE.read_key( );
            if (MEMBER == invite.self) {
                SigningKey signing;
                FILE.read(signing.view( ));
                sender.emplace(std::move(chain), std::move(signing), CONTEXT);
            } else {
                receivers.push_back(
                    {.member   = MEMBER,
                     .receiver = GroupReceiver(std::move(chain),
                                               FILE.read_public<VerifyKey>( ),
                                               CONTEXT)});
            }
        }
        if (!sender) {
            throw std::invalid_argument("private room excludes this device");
        }
        invite.rooms.push_back({.number  = NUMBER,
                                .outer   = std::move(outer),
                                .sender  = std::move(*sender),
                                .members = std::move(receivers)});
    }
    return invite;
}

}  // namespace patchbay::chat::private_chat

#endif
