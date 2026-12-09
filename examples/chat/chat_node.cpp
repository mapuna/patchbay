/*
 * embed the installed patchbay cluster in a chat worker. admit viewer
 * connections at their booked destination, drive committed source
 * attempts through the chat origin, and deliver authorized text through
 * local readers or a shared peer relay.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <set>
#include <sstream>
#include <string_view>

#include "chat_media.hpp"

namespace patchbay::chat {
namespace {

constexpr auto        SOURCE_POLL             = std::chrono::milliseconds(250);
constexpr std::size_t MAX_SUBSCRIPTIONS       = 16;
constexpr std::size_t SOURCE_PLACEMENT_FIELDS = 3;
constexpr std::size_t ADMISSION_FIELDS        = 3;
constexpr std::size_t BLOCK_FIELDS            = 3;

struct Member {
    NodeId      node;
    std::string chat_address;
    std::string control_address;
    std::string certificate_dns;
};

struct Configuration {
    ClusterOptions                     cluster;
    ClusterTls                         tls;
    std::string                        origin;
    std::string                        chat_listener;
    std::vector<Member>                members;
    bool                               peer_hopping = false;
    std::map<std::string, std::string> peer_origins;
};

[[nodiscard]] Member parse_member(std::string_view specification) {
    constexpr auto EXPECTED =
        "expected node,chat-address,raft-address[,certificate-dns]";
    const auto NAME_END = specification.find(',');
    const auto NAME     = specification.substr(0, NAME_END);
    if (NAME_END == std::string_view::npos || !name_is_valid(NAME)) {
        throw std::invalid_argument(EXPECTED);
    }
    specification.remove_prefix(NAME_END + 1);
    const auto CHAT_END = specification.find(',');
    if (CHAT_END == std::string_view::npos) {
        throw std::invalid_argument(EXPECTED);
    }
    const auto CHAT = specification.substr(0, CHAT_END);
    specification.remove_prefix(CHAT_END + 1);
    const auto CONTROL_END = specification.find(',');
    const auto CONTROL     = specification.substr(0, CONTROL_END);
    const auto ENDPOINT    = parse_tcp_endpoint(CONTROL);
    if (CONTROL_END == std::string_view::npos && ENDPOINT.ipv6_literal) {
        throw std::invalid_argument(
            "an ipv6 peer address requires a certificate dns name");
    }
    const auto CERTIFICATE = CONTROL_END == std::string_view::npos
                                 ? ENDPOINT.host
                                 : specification.substr(CONTROL_END + 1);
    if (CERTIFICATE.empty( ) ||
        CERTIFICATE.find(',') != std::string_view::npos) {
        throw std::invalid_argument(EXPECTED);
    }
    return {.node            = {.value = std::string(NAME)},
            .chat_address    = std::string(CHAT),
            .control_address = std::string(CONTROL),
            .certificate_dns = std::string(CERTIFICATE)};
}

[[nodiscard]] std::string read_pem(const std::filesystem::path& name) {
    const std::ifstream INPUT(name, std::ios::binary);
    if (!INPUT) {
        throw std::runtime_error("could not read " + name.string( ));
    }
    std::ostringstream contents;
    contents << INPUT.rdbuf( );
    return std::move(contents).str( );
}

[[nodiscard]] Configuration configure(std::span<char*> args) {
    constexpr std::size_t FIRST_MEMBER = 7;
    constexpr std::size_t ORIGIN       = 6;
    constexpr auto        RPC_TIMEOUT  = std::chrono::milliseconds(350);
    if (args.size( ) <= FIRST_MEMBER) {
        throw std::invalid_argument(
            "usage: chat-node coordinator|peer node incarnation state-dir "
            "pem-dir origin "
            "node,chat-address,raft-address[,certificate-dns] [...]");
    }
    const std::string MODE(args[1]);
    const std::string NAME(args[2]);
    const std::string INCARNATION(args[3]);
    if ((MODE != "coordinator" && MODE != "peer") || !name_is_valid(NAME) ||
        !name_is_valid(INCARNATION)) {
        throw std::invalid_argument("invalid mode or process identity");
    }
    Configuration config;
    auto&         cluster     = config.cluster;
    cluster.rpc_timeout       = RPC_TIMEOUT;
    cluster.local             = {.cluster_id    = "chat-" + MODE,
                                 .mode          = MODE == "peer" ? CoordinationMode::PEER
                                                                 : CoordinationMode::COORDINATOR,
                                 .node_id       = {.value = NAME},
                                 .incarnation   = {.value = INCARNATION},
                                 .session_limit = 64};
    cluster.storage_directory = args[4];
    std::filesystem::create_directories(cluster.storage_directory);
    cluster.storage = std::filesystem::exists(cluster.storage_directory /
                                              "session-shard-0.db")
                          ? ClusterStorage::REOPEN
                          : ClusterStorage::CREATE;
    const std::filesystem::path PEM(args[5]);
    config.tls    = {.trusted_roots     = read_pem(PEM / "root.crt"),
                     .private_key       = read_pem(PEM / (NAME + ".key")),
                     .certificate_chain = read_pem(PEM / (NAME + ".crt"))};
    config.origin = args[ORIGIN];
    // read deployment configuration before constructing the cluster.
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    if (const char* const PRIVACY = std::getenv("CHAT_PRIVACY_MODE")) {
        config.peer_hopping = std::string_view(PRIVACY) == "peer-hopping";
    }

    std::vector<ClusterVoter> voters;
    for (const char* const SPECIFICATION : args.subspan(FIRST_MEMBER)) {
        const auto& member =
            config.members.emplace_back(parse_member(SPECIFICATION));
        if (config.peer_hopping) {
            static_cast<void>(parse_tcp_endpoint(member.chat_address));
            const auto SEPARATOR = member.chat_address.rfind(':');
            config.peer_origins.emplace(
                member.node.value,
                member.chat_address.substr(0, SEPARATOR + 1) +
                    std::string(parse_tcp_endpoint(config.origin).port));
        }
        cluster.endpoints.push_back(
            {.node              = member.node,
             .address           = member.control_address,
             .certificate_dns   = member.certificate_dns,
             .voter_incarnation = NodeIncarnation{.value = "chat-replica"}});
        voters.push_back({.node = member.node,
                          .id = static_cast<std::int32_t>(voters.size( ) + 1)});
        if (member.node.value == NAME) {
            config.chat_listener =
                config.peer_hopping
                    ? member.chat_address
                    : "*:" + std::string(
                                 parse_tcp_endpoint(member.chat_address).port);
            // the ordinary chat uses a wildcard for both ip families.
            cluster.listener =
                config.peer_hopping
                    ? member.control_address
                    : "[::]:" +
                          std::string(
                              parse_tcp_endpoint(member.control_address).port);
        }
    }
    if (config.chat_listener.empty( )) {
        throw std::invalid_argument(
            "local node is missing from the member list");
    }
    cluster.shards.assign(MODE == "peer" ? 2U : 1U, voters);
    return config;
}

[[nodiscard]] bool accepted(CoreUpdate update) {
    return update.status == CoreStatus::APPLIED ||
           update.status == CoreStatus::UNCHANGED;
}

[[nodiscard]] std::string operation_id( ) {
    thread_local std::random_device entropy;
    std::ostringstream              value;
    value << std::hex << entropy( ) << '-' << entropy( ) << '-' << entropy( );
    return std::move(value).str( );
}

class View {
public:
    [[nodiscard]] bool deliver(Channel& socket, ClusterCore& core, Media& media,
                               const SessionAdmissionTicket& ticket,
                               const SubscriptionTarget&     target) {
        const auto ROUTE = core.resolve_route(target);
        if (ROUTE.stream != stream) {
            local_feed.reset( );
            remote_feed.reset( );
            stream = ROUTE.stream;
            if (stream && ROUTE.kind == SubscriptionRouteKind::LOCAL) {
                local_feed = media.local(*stream);
                if (local_feed) {
                    cursor = local_feed->cursor( );
                }
            }
            if (stream && ROUTE.kind == SubscriptionRouteKind::REMOTE) {
                remote_feed = core.subscribe_relay(ticket, target);
            }
            if (!announce(socket, target, ROUTE)) {
                return false;
            }
        }
        if (!stream) {
            return true;
        }
        if (ROUTE.kind == SubscriptionRouteKind::LOCAL) {
            return deliver_local(socket, media, target);
        }
        return deliver_remote(socket, core, ticket, target);
    }

private:
    [[nodiscard]] static bool announce(Channel&                  socket,
                                       const SubscriptionTarget& target,
                                       const SubscriptionRoute&  route) {
        if (!route.stream) {
            return socket.write(
                {"ROUTE", target.source_id.value, "unavailable"});
        }
        return socket.write(
            {"ROUTE", target.source_id.value,
             route.kind == SubscriptionRouteKind::LOCAL ? "local" : "remote",
             route.stream->assignment.owner_id.value,
             route.stream->stream_instance_id.value});
    }

    [[nodiscard]] bool deliver_local(Channel& socket, Media& media,
                                     const SubscriptionTarget& target) {
        if (!stream) {
            return true;
        }
        if (!local_feed) {
            local_feed = media.local(*stream);
            if (!local_feed) {
                return true;
            }
            cursor = local_feed->cursor( );
        }
        const auto CHUNK = local_feed->read(cursor, Clock::duration::zero( ));
        if (CHUNK.data) {
            return socket.write(*CHUNK.data);
        }
        if (CHUNK.status == Feed::Status::OVERRUN) {
            local_feed.reset( );
            return socket.write({"GAP", target.source_id.value});
        }
        return true;
    }

    [[nodiscard]] bool deliver_remote(Channel& socket, ClusterCore& core,
                                      const SessionAdmissionTicket& ticket,
                                      const SubscriptionTarget&     target) {
        if (!remote_feed) {
            remote_feed = core.subscribe_relay(ticket, target);
            if (!remote_feed) {
                return true;
            }
        }
        const auto CHUNK = remote_feed->read(Clock::duration::zero( ));
        if (CHUNK.chunk) {
            return socket.write(*CHUNK.chunk);
        }
        if (CHUNK.state != ClusterRelayState::RECEIVING) {
            remote_feed.reset( );
        }
        return CHUNK.state != ClusterRelayState::OVERRUN ||
               socket.write({"GAP", target.source_id.value});
    }

    std::optional<StreamInstance>             stream;
    std::shared_ptr<Feed>                     local_feed;
    std::unique_ptr<ClusterRelaySubscription> remote_feed;
    std::uint64_t                             cursor = 0;
};

class Node {
public:
    explicit Node(Configuration configuration)
        : config(std::move(configuration)),
          media(config.origin, config.peer_origins),
          core(config.cluster, config.tls, media.relay_host( )) {}

    void run( ) {
        for (;;) {
            const auto RESULT = core.join_node( );
            if (RESULT == CoreStatus::APPLIED ||
                RESULT == CoreStatus::UNCHANGED) {
                break;
            }
            if (RESULT == CoreStatus::CONFLICT) {
                throw std::runtime_error(
                    "the previous worker incarnation must be retired before "
                    "joining");
            }
            std::this_thread::sleep_for(SOURCE_POLL);
        }
        const std::jthread OWNER(
            [this](const std::stop_token& stop) { monitor(stop); });
        std::cout << "READY " << config.cluster.local.node_id.value << '\n'
                  << std::flush;
        serve(config.chat_listener,
              [this](Channel& socket) { handle(socket); });
    }

private:
    [[nodiscard]] std::optional<ClusterSourceOwner> owner_for(
        const SourceId& source, const Frame& fields) {
        std::vector<NodeId> eligible;
        if (fields.size( ) == SOURCE_PLACEMENT_FIELDS) {
            eligible.push_back({.value = fields.at(2)});
        } else {
            for (const auto& member : config.members) {
                eligible.push_back(member.node);
            }
        }
        return core.choose_source_owner(source, eligible);
    }

    void register_source(Channel& socket, const Frame& fields) {
        const SourceId ID{.value = fields.at(1)};
        static_cast<void>(core.register_source(ID, "chat-register", ID.value));
        const auto SOURCE = core.read_source(ID);
        if (!SOURCE) {
            static_cast<void>(socket.write({"WAIT", "source registration"}));
            return;
        }
        if (SOURCE->assignment) {
            static_cast<void>(socket.write(
                {"OWNER", ID.value, SOURCE->assignment->owner_id.value}));
            return;
        }
        const auto OWNER = owner_for(ID, fields);
        if (OWNER && accepted(core.assign_source(ID, operation_id( ),
                                                 SOURCE->revision, *OWNER))) {
            static_cast<void>(
                socket.write({"OWNER", ID.value, OWNER->node.value}));
        } else {
            static_cast<void>(socket.write({"WAIT", "source placement"}));
        }
    }

    void move_source(Channel& socket, const Frame& fields) {
        const SourceId ID{.value = fields.at(1)};
        const auto     SOURCE = core.read_source(ID);
        if (!SOURCE || !SOURCE->assignment) {
            static_cast<void>(
                socket.write({"ERROR", "source has no assignment"}));
            return;
        }
        if (SOURCE->assignment->owner_id.value == fields.at(2) &&
            !SOURCE->retiring) {
            static_cast<void>(socket.write({"OWNER", ID.value, fields.at(2)}));
            return;
        }
        const auto OWNER = owner_for(ID, fields);
        if (!OWNER) {
            static_cast<void>(
                socket.write({"WAIT", "destination worker unavailable"}));
            return;
        }
        if (SOURCE->attempt && !inactive(*SOURCE)) {
            if (!SOURCE->retiring) {
                static_cast<void>(core.begin_retirement(
                    *SOURCE->attempt, operation_id( ), SOURCE->revision));
            } else {
                // the origin fences this exact attempt even if the old owner is
                // isolated.
                const auto OBSERVED = media.retire(*SOURCE->attempt);
                if (std::holds_alternative<UpstreamInactive>(
                        OBSERVED.outcome)) {
                    static_cast<void>(core.record_observation(
                        OBSERVED, operation_id( ), SOURCE->revision));
                }
            }
            static_cast<void>(
                socket.write({"WAIT", "previous attempt must retire"}));
            return;
        }
        if (accepted(core.assign_source(ID, operation_id( ), SOURCE->revision,
                                        *OWNER))) {
            static_cast<void>(
                socket.write({"OWNER", ID.value, OWNER->node.value}));
        } else {
            static_cast<void>(socket.write({"WAIT", "source placement"}));
        }
    }

    void retire_source(Channel& socket, const std::string& name) {
        const auto SOURCE = core.read_source({.value = name});
        if (!SOURCE || !SOURCE->attempt) {
            static_cast<void>(socket.write({"WAIT", "source authority"}));
            return;
        }
        const bool RETIRING =
            SOURCE->retiring ||
            accepted(core.begin_retirement(*SOURCE->attempt, operation_id( ),
                                           SOURCE->revision));
        static_cast<void>(socket.write({RETIRING ? "RETIRING" : "WAIT", name}));
    }

    [[nodiscard]] static bool inactive(const SourceSnapshot& source) {
        return source.observation && std::holds_alternative<UpstreamInactive>(
                                         source.observation->outcome);
    }

    void drive(const SourceDirectoryEntry& item) {
        const auto& source = item.source;
        if (!source.assignment ||
            source.assignment->owner_id != config.cluster.local.node_id ||
            source.assignment->owner_incarnation !=
                config.cluster.local.incarnation) {
            return;
        }
        if ((!source.attempt || inactive(source)) && !source.retiring) {
            if (media.publisher_present(item.id)) {
                static_cast<void>(core.authorize_attempt(
                    item.id, operation_id( ), source.revision,
                    UpstreamAttemptId{.value = operation_id( )}));
            }
            return;
        }
        if (!source.attempt || inactive(source)) {
            return;
        }
        const auto READY = source.observation
                               ? source.observation->ready_stream( )
                               : std::nullopt;
        if (!source.retiring && READY && media.local(*READY)) {
            return;
        }
        auto operation = READY ? ClusterSourceOperation::INSPECT
                               : ClusterSourceOperation::ACQUIRE;
        if (source.retiring) {
            operation = ClusterSourceOperation::RETIRE;
        }
        const auto RESULT =
            core.dispatch_source(media, operation, *source.attempt,
                                 operation_id( ), source.revision);
        if (RESULT && RESULT->source_revision) {
            static_cast<void>(core.record_observation(
                *RESULT, operation_id( ), *RESULT->source_revision));
        }
    }

    void monitor(const std::stop_token& stop) {
        while (!stop.stop_requested( )) {
            try {
                if (const auto DIRECTORY = core.read_source_directory( )) {
                    for (const auto& item : DIRECTORY->entries) {
                        drive(item);
                    }
                }
            } catch (const std::exception& failure) {
                std::osyncstream(std::cerr)
                    << "source monitor: " << failure.what( ) << '\n';
            }
            std::this_thread::sleep_for(SOURCE_POLL);
        }
    }

    void reserve(Channel& socket, const Frame& fields) {
        const auto GENERATION = parse_unsigned(fields.at(2));
        if (!GENERATION) {
            static_cast<void>(
                socket.write({"ERROR", "invalid viewer generation"}));
            return;
        }
        SessionAdmissionRequest request{
            .request_id = fields.at(1) + "-" + fields.at(2),
            .connection = {.session_id = {.value = fields.at(1)},
                           .generation = {.value = *GENERATION}}};
        if (fields.size( ) == 4) {
            const auto& worker   = fields.back( );
            auto&       eligible = request.eligible_nodes.emplace( );
            if (fields.front( ) == "ADMIT_OTHER") {
                for (const auto& member : config.members) {
                    if (member.node.value != worker) {
                        eligible.push_back(member.node);
                    }
                }
            } else {
                eligible.push_back({.value = worker});
            }
        }
        const auto ADMISSION = core.client_admission( );
        const auto RESULT    = ADMISSION->reserve_session(request);
        if (const auto* ticket = std::get_if<SessionAdmissionTicket>(&RESULT)) {
            const auto AT = std::ranges::find(
                config.members, ticket->serving_node_id, &Member::node);
            if (AT != config.members.end( )) {
                static_cast<void>(
                    socket.write(offer_ticket(AT->chat_address, *ticket)));
                return;
            }
        }
        if (std::holds_alternative<SessionAdmissionAlreadyBound>(RESULT)) {
            static_cast<void>(socket.write({"BOUND_ALREADY"}));
            return;
        }
        static_cast<void>(socket.write({"WAIT", "viewer admission"}));
    }

    [[nodiscard]] bool change_subscription(
        Channel& socket, const Frame& command,
        const SessionAdmissionTicket&       ticket,
        std::map<SubscriptionTarget, View>& views, std::uint64_t& revision,
        bool revoked = false) {
        if (command.size( ) != 2 || !name_is_valid(command.at(1))) {
            return socket.write({"ERROR", "expected a source name"});
        }
        const SubscriptionTarget TARGET{.source_id = {.value = command.at(1)},
                                        .representation = CHAT_TEXT};
        const bool               ADDING = command.front( ) == "SUB";
        if (ADDING &&
            (views.size( ) >= MAX_SUBSCRIPTIONS && !views.contains(TARGET))) {
            return socket.write({"ERROR", "subscription limit"});
        }
        // the chat example's host publishes a public text catalog.
        if (ADDING) {
            if (blocked_sources(ticket).contains(TARGET.source_id.value)) {
                return socket.write(
                    {"ERROR", "source is blocked for this viewer"});
            }
            const auto SOURCE = core.read_source(TARGET.source_id);
            if (!SOURCE || SOURCE->removed) {
                return socket.write({"ERROR", "source is unavailable"});
            }
        }
        std::vector<SubscriptionTarget> desired;
        for (const auto& [target, view] : views) {
            if (target != TARGET) {
                desired.push_back(target);
            }
        }
        if (ADDING) {
            desired.push_back(TARGET);
        }
        const auto UPDATE = core.set_subscriptions(ticket, revision, desired);
        if (!accepted(UPDATE)) {
            return !revoked &&
                   socket.write({"ERROR", "subscription was not applied"});
        }
        revision = UPDATE.revision;
        if (ADDING) {
            views.try_emplace(TARGET);
        } else {
            views.erase(TARGET);
        }
        if (revoked) {
            return socket.write({"REVOKED", TARGET.source_id.value});
        }
        return socket.write(
            {ADDING ? "SUBSCRIBED" : "UNSUBSCRIBED", TARGET.source_id.value});
    }

    [[nodiscard]] std::set<std::string> blocked_sources(
        const SessionAdmissionTicket& ticket) const {
        const std::scoped_lock LOCK(access_mutex);
        const auto FOUND = blocked.find(ticket.connection.session_id.value);
        return FOUND == blocked.end( ) ? std::set<std::string>{ }
                                       : FOUND->second;
    }

    [[nodiscard]] bool withdraw_access(
        Channel& socket, const SessionAdmissionTicket& ticket,
        std::map<SubscriptionTarget, View>& views, std::uint64_t& revision) {
        for (const auto& source : blocked_sources(ticket)) {
            if (views.contains({.source_id      = {.value = source},
                                .representation = CHAT_TEXT}) &&
                !change_subscription(socket, {"UNSUB", source}, ticket, views,
                                     revision, true)) {
                return false;
            }
        }
        return true;
    }

    void viewer(Channel& socket, const Frame& fields) {
        const auto TICKET = parse_ticket(std::span(fields).subspan(1));
        if (!TICKET) {
            static_cast<void>(socket.write({"ERROR", "invalid viewer ticket"}));
            return;
        }
        const auto ADMISSION = core.client_admission( );
        const auto BINDING = ADMISSION->prepare_connection(TICKET->connection);
        if (!BINDING ||
            BINDING->bind_session(*TICKET) != SessionBindResult::BOUND) {
            static_cast<void>(
                socket.write({"ERROR", "viewer ticket could not bind"}));
            return;
        }
        if (!socket.write({"BOUND", TICKET->serving_node_id.value,
                           TICKET->serving_incarnation.value})) {
            return;
        }
        std::map<SubscriptionTarget, View> views;
        std::uint64_t                      revision = 0;
        while (socket.open( )) {
            const auto COMMAND = socket.read(POLL_INTERVAL);
            if (COMMAND && COMMAND->front( ) == "QUIT") {
                return;
            }
            if (COMMAND &&
                !viewer_command(socket, *COMMAND, *TICKET, views, revision)) {
                return;
            }
            if (!withdraw_access(socket, *TICKET, views, revision)) {
                return;
            }
            for (auto& [target, view] : views) {
                if (!view.deliver(socket, core, media, *TICKET, target)) {
                    return;
                }
            }
        }
    }

    [[nodiscard]] bool list_sources(Channel& socket) {
        const auto DIRECTORY = core.read_source_directory( );
        if (!DIRECTORY) {
            return socket.write({"ERROR", "source directory unavailable"});
        }
        for (const auto& item : DIRECTORY->entries) {
            if (item.source.removed) {
                continue;
            }
            const auto& assignment = item.source.assignment;
            if (!socket.write(
                    {"SOURCE", item.id.value,
                     assignment ? assignment->owner_id.value : "-"})) {
                return false;
            }
        }
        return socket.write({"END"});
    }

    [[nodiscard]] bool viewer_command(Channel& socket, const Frame& command,
                                      const SessionAdmissionTicket& ticket,
                                      std::map<SubscriptionTarget, View>& views,
                                      std::uint64_t& revision) {
        const auto& verb = command.front( );
        if (verb == "PING" && command.size( ) == 1) {
            return socket.write({"PONG"});
        }
        if (verb == "SUB" || verb == "UNSUB") {
            return change_subscription(socket, command, ticket, views,
                                       revision);
        }
        return verb == "LIST"
                   ? list_sources(socket)
                   : socket.write({"ERROR", "unknown viewer command"});
    }

    void handle(Channel& socket) {
        const auto FRAME = socket.read( );
        if (!FRAME) {
            return;
        }
        const auto& verb = FRAME->front( );
        const auto  SIZE = FRAME->size( );
        if (verb == "PING" && SIZE == 1) {
            static_cast<void>(
                socket.write({"READY", config.cluster.local.node_id.value}));
        } else if (config.peer_hopping && verb == "SPEND" && SIZE == 2 &&
                   FRAME->at(1).size( ) == MAX_NAME_BYTES &&
                   name_is_valid(FRAME->at(1))) {
            const auto RESULT = core.register_source(
                {.value = FRAME->at(1)}, operation_id( ), "spent-chat-grant");
            static_cast<void>(socket.write(
                {RESULT.status == CoreStatus::APPLIED ? "SPENT" : "DENIED"}));
        } else if (verb == "BIND") {
            viewer(socket, *FRAME);
        } else if (verb == "RETIRE" && SIZE == 2 &&
                   name_is_valid(FRAME->at(1))) {
            retire_source(socket, FRAME->at(1));
        } else if ((verb == "REGISTER" || verb == "MOVE") && SIZE >= 2 &&
                   SIZE <= SOURCE_PLACEMENT_FIELDS &&
                   name_is_valid(FRAME->at(1))) {
            if (verb == "REGISTER") {
                register_source(socket, *FRAME);
            } else if (SIZE == SOURCE_PLACEMENT_FIELDS) {
                move_source(socket, *FRAME);
            }
        } else if (((verb == "ADMIT" && SIZE == ADMISSION_FIELDS) ||
                    ((verb == "ADMIT" || verb == "ADMIT_OTHER") && SIZE == 4 &&
                     name_is_valid(FRAME->back( )))) &&
                   name_is_valid(FRAME->at(1))) {
            reserve(socket, *FRAME);
        } else if (verb == "BLOCK" && SIZE == BLOCK_FIELDS &&
                   name_is_valid(FRAME->at(1)) && name_is_valid(FRAME->at(2))) {
            {
                const std::scoped_lock LOCK(access_mutex);
                blocked[FRAME->at(1)].insert(FRAME->at(2));
            }
            static_cast<void>(
                socket.write({"BLOCKED", FRAME->at(1), FRAME->at(2)}));
        } else {
            static_cast<void>(socket.write({"ERROR", "unknown chat command"}));
        }
    }

    Configuration                                config;
    Media                                        media;
    ClusterCore                                  core;
    mutable std::mutex                           access_mutex;
    std::map<std::string, std::set<std::string>> blocked;
};

}  // namespace
}  // namespace patchbay::chat

int main(int argc, char** argv) {
    try {
        patchbay::chat::Node worker(patchbay::chat::configure(
            std::span(argv, static_cast<std::size_t>(argc))));
        worker.run( );
    } catch (const std::exception& failure) {
        std::cerr << failure.what( ) << '\n';
        return 1;
    }
}
