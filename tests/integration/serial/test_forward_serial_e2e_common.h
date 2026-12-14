#ifndef HPP_GUARD_TESTS_INTEGRATION_SERIAL_TEST_FORWARD_SERIAL_E2E_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_SERIAL_TEST_FORWARD_SERIAL_E2E_COMMON_H

// The two-live-transport relay acceptance substrate, driven entirely through the public node facade. A serial-attached
// origin, a relay owning BOTH a serial and a TCP session, and a TCP-attached consumer stand up on ONE shared io_context
// with NO direct origin<->consumer path. Session A is a real openpty serial link: the origin adopts the pty MASTER (which
// has no device name) as an inbound session, and the relay dials the SLAVE by its ptsname. Session B is a real TCP
// loopback: the relay listens on an ephemeral port and the consumer dials it. Everything is reconstructed per cold run,
// so each run is an independent cold establishment of BOTH sessions rather than one warm relay polled repeatedly.

#include "test_serial_common.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/serial_policy.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/serial_transport.h"

#include "plexus/node.h"
#include "plexus/node_options.h"
#include "plexus/target_profile.h"

#include "plexus/io/endpoint.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/graph/participant_record.h"

#include "plexus/testing/inspect.h"

#include <asio/io_context.hpp>

#include <span>
#include <array>
#include <string>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <utility>
#include <optional>
#include <algorithm>
#include <string_view>
#include <type_traits>

namespace forward_serial_e2e_fixture {

namespace pasio = plexus::asio;
namespace graph = plexus::graph;
using plexus::node_id;
using serial_fixture::pty_pair;
using serial_fixture::adopt_channel;
using serial_fixture::k_pump_bound;

using origin_node   = plexus::node<pasio::serial_policy, pasio::serial_transport>;
using relay_node    = plexus::node<plexus::relay<pasio::asio_policy>, pasio::serial_transport, pasio::asio_transport>;
using consumer_node = plexus::node<pasio::asio_policy, pasio::asio_transport>;

inline node_id id_of(std::uint8_t seed)
{
    node_id id{};
    id[0] = std::byte{seed};
    return id;
}

// Records how many warn lines the node emitted and, of those, how many were self_check() posture disclosures (tagged
// "(self_check)" by node.h) — so a test proves relay-posture disclosure is never silent without coupling to the wording.
struct capturing_logger final : plexus::log::logger
{
    capturing_logger()
            : count(0)
            , self_checks(0)
    {
    }

    void warn(std::string_view message) override
    {
        ++count;
        if(message.find("self_check") != std::string_view::npos)
            ++self_checks;
    }

    std::size_t count;
    std::size_t self_checks;
};

// The complete session whose HANDSHAKE-PROVEN identity is `proven`, if any (slots key by endpoint hash, not the proven
// id, so a session is found by peer_identity, never a keyed lookup).
template<typename Node>
inline decltype(plexus::testing::inspect(std::declval<Node &>()).engine().sessions().directory().session_for(node_id{})) session_to(Node &n, const node_id &proven)
{
    decltype(plexus::testing::inspect(n).engine().sessions().directory().session_for(proven)) found = nullptr;
    plexus::testing::inspect(n).engine().sessions().registry().for_each_connected(
            [&](const node_id &, auto &s)
            {
                if(s.status().peer_identity() == proven)
                    found = &s;
            });
    return found;
}

template<typename Node>
inline bool connected(Node &n, const node_id &proven)
{
    return session_to(n, proven) != nullptr;
}

inline const graph::participant_record *find_participant(const consumer_node &c, const node_id &id)
{
    std::array<graph::participant_record, 8> buf{};
    const auto res = c.participants(buf);
    const std::span<const graph::participant_record> parts{buf.data(), res.count};
    static graph::participant_record hit{};
    const auto it = std::find_if(parts.begin(), parts.end(), [&](const auto &r) { return r.id == id; });
    if(it == parts.end())
        return nullptr;
    hit = *it;
    return &hit;
}

// Three fresh nodes plus their borrowed substrate, reconstructed per run. bring_up_serial and bring_up_tcp establish
// the two live sessions cold; kill_origin closes the origin so the relay withdraws the relayed peer over session B. A
// killed node is closed and destroyed once nothing of it is left to run; the cluster itself is destroyed without its
// executor running again.
struct cold_cluster
{
    ::asio::io_context io;

    pty_pair pty;
    std::string slave_device;
    plexus::io::endpoint serial_line;

    plexus::discovery::static_discovery odisc;
    plexus::discovery::static_discovery rdisc;
    plexus::discovery::static_discovery cdisc;
    plexus::discovery::static_discovery o2disc;

    pasio::serial_transport origin_serial;
    pasio::serial_transport relay_serial;
    pasio::asio_transport relay_tcp;
    pasio::asio_transport consumer_tcp;
    pasio::asio_transport origin2_tcp;

    // A revived relay is a fresh node under the SAME relay_id on fresh transports and a fresh serial line (the first
    // incarnation's slave fd closed on its death). Declared BEFORE relay so they outlive the node that borrows them.
    std::optional<pty_pair> revive_pty;
    std::optional<pasio::serial_transport> revive_relay_serial;
    std::optional<pasio::asio_transport> revive_relay_tcp;

    node_id origin_id;
    node_id relay_id;
    node_id consumer_id;
    node_id origin2_id;

    capturing_logger relay_log;
    capturing_logger consumer_log;

    std::optional<origin_node> origin;
    std::optional<relay_node> relay;
    consumer_node consumer;
    std::optional<consumer_node> origin2;

    std::uint16_t tcp_port;

    explicit cold_cluster(plexus::io::route_usage consumer_usage = plexus::io::route_usage::prefer_direct, plexus::io::route_usage origin_usage = plexus::io::route_usage::prefer_direct)
            : slave_device{::ptsname(pty.master)}
            , serial_line{"serial", slave_device + "@115200"}
            , odisc({})
            , rdisc({})
            , cdisc({})
            , o2disc({})
            , origin_serial(io)
            , relay_serial(io)
            , relay_tcp(io)
            , consumer_tcp(io)
            , origin2_tcp(io)
            , origin_id{id_of(0x01)}
            , relay_id{id_of(0x02)}
            , consumer_id{id_of(0x03)}
            , origin2_id{id_of(0x04)}
            , consumer{io, cdisc, consumer_id, consumer_tcp, logged(usage_options("consumer", consumer_usage), consumer_log)}
            , tcp_port(0)
    {
        relay.emplace(io, rdisc, relay_id, relay_serial, relay_tcp, logged(named("relay"), relay_log));
        origin.emplace(io, odisc, origin_id, origin_serial, usage_options("origin", origin_usage));
    }

    static plexus::node_options logged(plexus::node_options opts, capturing_logger &log)
    {
        opts.logger = &log;
        return opts;
    }

    static plexus::node_options usage_options(std::string_view n, plexus::io::route_usage usage)
    {
        plexus::node_options opts = named(n);
        opts.routes.usage         = usage;
        return opts;
    }

    static plexus::node_options named(std::string_view n)
    {
        using namespace std::chrono_literals;
        plexus::node_options opts;
        opts.name          = std::string{n};
        opts.reconnect     = plexus::io::reconnect_options{200ms, 5s, std::nullopt, std::nullopt};
        std::uint64_t seed = 0x9E3779B97F4A7C15ull;
        for(char c : n)
            seed = (seed ^ static_cast<std::uint8_t>(c)) * 1099511628211ull;
        opts.redial_seed     = seed;
        opts.handshake_retry = 8;
        return opts;
    }

    template<typename Pred>
    void pump(Pred pred)
    {
        plexus::testing::pump_until(io, pred, k_pump_bound);
    }

    // Session A: the relay dials the slave by its ptsname (the slave is the only path-addressable end), THEN the origin
    // adopts the pty master as an inbound session. The order matters: a master read armed while no slave is open reads
    // EOF and tears the master channel down, so the slave must be open first. The relay owns the sole slave handle.
    void bring_up_serial()
    {
        ::close(pty.take_slave());
        relay->dial(serial_line);
        serial_fixture::settle(io, std::chrono::milliseconds(50));
        plexus::testing::inspect(*origin).engine().sessions().registry().accept_session(adopt_channel(io, pty.take_master()));
        pump([&] { return connected(*relay, origin_id) && connected(*origin, relay_id); });
    }

    // Session B: the relay listens on an ephemeral TCP port; the consumer dials the resolved port. The
    // relay lifts the origin as an origin and replays its peer_report onto the fresh session.
    void bring_up_tcp()
    {
        relay->listen({"tcp", "127.0.0.1:0"});
        tcp_port = relay_tcp.port();
        consumer.dial({"tcp", "127.0.0.1:" + std::to_string(tcp_port)});
        pump([&] { return connected(consumer, relay_id) && connected(*relay, consumer_id); });
    }

    // A second, non-declining origin dials the relay's TCP listener so the relay lifts it as a reported
    // origin — the positive control that a declining origin's absence downstream is the decline, not a
    // broken fixture. Requires bring_up_tcp first (the relay's port is resolved there).
    void bring_up_origin2()
    {
        origin2.emplace(io, o2disc, origin2_id, origin2_tcp, named("origin2"));
        origin2->dial({"tcp", "127.0.0.1:" + std::to_string(tcp_port)});
        pump([&] { return connected(*origin2, relay_id) && connected(*relay, origin2_id); });
    }

    template<typename Node>
    void destroy_once_closed(std::optional<Node> &n)
    {
        bool closed = false;
        n->on_closed([&closed] { closed = true; });
        pump([&] { return closed; });
        n.reset();
    }

    // The relay hangs up the origin's line first: the line is freed with the origin, and the kernel may give its name to
    // another terminal. Dropping that session withdraws the relayed peer.
    void kill_origin()
    {
        serial_fixture::settle(io, std::chrono::milliseconds(20));
        relay->hang_up(serial_line);
        origin->close();
        destroy_once_closed(origin);
    }

    // A closing relay withdraws no origin, so the consumer sees only the path drop and the origin degrades to
    // UNREACHABLE-NOT-DEAD (a serial-leg-down retires it to disappeared).
    void kill_relay()
    {
        serial_fixture::settle(io, std::chrono::milliseconds(20));
        relay->close();
        destroy_once_closed(relay);
    }

    // Reconstruct the relay under the SAME identity on fresh transports and re-establish BOTH legs, so the consumer can
    // observe the relayed path recover without identity churn. A fresh pty is needed: the dead incarnation's slave fd
    // closed, EOF-tearing the origin's inbound serial session, so the origin adopts a fresh master while the revived relay
    // dials the fresh slave (same order dependence as bring_up_serial). It listens on a fresh port that the consumer dials.
    void revive_relay()
    {
        serial_fixture::settle(io, std::chrono::milliseconds(20));
        revive_pty.emplace();
        serial_line = {"serial", std::string{::ptsname(revive_pty->master)} + "@115200"};
        revive_relay_serial.emplace(io);
        revive_relay_tcp.emplace(io);
        relay.emplace(io, rdisc, relay_id, *revive_relay_serial, *revive_relay_tcp, logged(named("relay"), relay_log));

        ::close(revive_pty->take_slave());
        relay->dial(serial_line);
        serial_fixture::settle(io, std::chrono::milliseconds(50));
        plexus::testing::inspect(*origin).engine().sessions().registry().accept_session(adopt_channel(io, revive_pty->take_master()));
        pump([&] { return connected(*relay, origin_id) && connected(*origin, relay_id); });

        relay->listen({"tcp", "127.0.0.1:0"});
        tcp_port = revive_relay_tcp->port();
        consumer.dial({"tcp", "127.0.0.1:" + std::to_string(tcp_port)});
        pump([&] { return connected(consumer, relay_id) && connected(*relay, consumer_id); });
    }
};

using host_node      = consumer_node;
using tcp_relay_node = plexus::node<plexus::relay<pasio::asio_policy>, pasio::asio_transport>;

// An all-TCP dual-homed substrate: origin, relay, and consumer are each an asio_transport node on one
// shared io_context. The consumer's single transport dials the relay (the relayed path) AND, later, the
// origin directly, so it is genuinely dual-homed to the one origin identity — the topology a
// serial-attached origin structurally cannot host. The relay's single transport both listens (the
// consumer dials in) and dials the origin, lifting it as a reported origin over the consumer's session.
struct dualhome_cluster
{
    ::asio::io_context io;

    plexus::discovery::static_discovery odisc;
    plexus::discovery::static_discovery rdisc;
    plexus::discovery::static_discovery cdisc;

    pasio::asio_transport origin_tcp;
    pasio::asio_transport relay_tcp;
    pasio::asio_transport consumer_tcp;

    node_id origin_id;
    node_id relay_id;
    node_id consumer_id;

    std::optional<host_node> origin;
    std::optional<tcp_relay_node> relay;
    host_node consumer;

    std::uint16_t origin_port;
    std::uint16_t relay_port;

    dualhome_cluster()
            : odisc({})
            , rdisc({})
            , cdisc({})
            , origin_tcp(io)
            , relay_tcp(io)
            , consumer_tcp(io)
            , origin_id{id_of(0x01)}
            , relay_id{id_of(0x02)}
            , consumer_id{id_of(0x03)}
            , consumer{io, cdisc, consumer_id, consumer_tcp, cold_cluster::named("consumer")}
            , origin_port(0)
            , relay_port(0)
    {
        relay.emplace(io, rdisc, relay_id, relay_tcp, cold_cluster::named("relay"));
        origin.emplace(io, odisc, origin_id, origin_tcp, cold_cluster::named("origin"));
        origin->listen({"tcp", "127.0.0.1:0"});
        origin_port = origin_tcp.port();
    }

    template<typename Pred>
    void pump(Pred pred)
    {
        plexus::testing::pump_until(io, pred, k_pump_bound);
    }

    // The relay dials the origin and lifts it, replaying its report onto any consumer session.
    void bring_up_relay_to_origin()
    {
        relay->dial({"tcp", "127.0.0.1:" + std::to_string(origin_port)});
        pump([&] { return connected(*relay, origin_id) && connected(*origin, relay_id); });
    }

    // The consumer dials the relay: it reaches the origin over the relayed path only.
    void bring_up_consumer_to_relay()
    {
        relay->listen({"tcp", "127.0.0.1:0"});
        relay_port = relay_tcp.port();
        consumer.dial({"tcp", "127.0.0.1:" + std::to_string(relay_port)});
        pump([&] { return connected(consumer, relay_id) && connected(*relay, consumer_id); });
    }

    // The consumer dials the origin directly on the SAME transport carrying its relay session: now one
    // live direct AND one live relayed path resolve to the one origin identity.
    void bring_up_consumer_to_origin_direct()
    {
        consumer.dial({"tcp", "127.0.0.1:" + std::to_string(origin_port)});
        pump([&] { return connected(consumer, origin_id) && connected(*origin, consumer_id); });
    }

    // Tear down ONLY the consumer's direct session to the origin, leaving consumer<->relay and relay<->origin live so the
    // relayed path re-arms. tear_down fires the disconnected edge the re-arm keys on without disturbing the other two.
    void drop_direct()
    {
        if(auto *direct = session_to(consumer, origin_id))
            direct->tear_down();
        pump([&] { return !connected(consumer, origin_id); });
    }
};

}

#endif
