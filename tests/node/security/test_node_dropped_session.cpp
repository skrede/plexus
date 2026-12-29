#include "test_seal_channel.h"
#include "node_security_common.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"
#include "plexus/executor_verbs.h"

#include "plexus/io/io_error.h"
#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/decorating_transport.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_timer.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/detail/compat.h"

#include "plexus/testing/test_clock.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace {

using namespace node_security_fixture;
using namespace std::chrono_literals;

using plexus::testing::test_clock;

struct clock_policy : plexus::executor_verbs<plexus::inproc::inproc_executor<test_clock>>
{
    using byte_channel_type = plexus::inproc::inproc_channel<test_clock>;
    using timer_type        = plexus::inproc::inproc_timer<test_clock>;
    using byte_owner        = std::shared_ptr<const void>;
};

// Sends that break their channel, which reports it before the send returns. Only a send under installed keys counts, and
// the first of those is the dialer's first heartbeat.
std::int32_t breaking_sends = 0;

template<typename Inner>
class breaking_channel : public test_seal_channel<Inner>
{
public:
    using test_seal_channel<Inner>::test_seal_channel;

    void send(std::span<const std::byte> bytes)
    {
        if(!this->keys() || breaking_sends == 0)
            return test_seal_channel<Inner>::send(bytes);
        --breaking_sends;
        this->close();
        report(plexus::io::io_error::connection_reset);
    }

    void on_error(plexus::detail::move_only_function<void(plexus::io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
        test_seal_channel<Inner>::on_error([this](plexus::io::io_error e) { report(e); });
    }

private:
    plexus::detail::move_only_function<void(plexus::io::io_error)> m_on_error_cb;

    void report(plexus::io::io_error e)
    {
        if(auto on_error = std::exchange(m_on_error_cb, nullptr))
            on_error(e);
    }
};

using clock_transport    = plexus::inproc::inproc_transport<test_clock>;
using breaking_transport = plexus::io::decorating_transport<clock_transport, clock_policy, breaking_channel>;
using breaking_node      = plexus::node<plexus::io::decorating_policy<clock_policy, breaking_channel>, breaking_transport>;

struct edge_trail final : plexus::io::observer
{
    std::string edges;

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        edges += "connected ";
    }

    void on_peer_ready(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        edges += "ready ";
    }

    void on_peer_disconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        edges += "disconnected ";
    }

    void on_peer_reconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        edges += "reconnected ";
    }

    void on_peer_dead(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        edges += "dead ";
    }
};

plexus::node_options clocked_opts(const attach_credentials &creds, bool eager, std::chrono::nanoseconds silence_limit, std::optional<std::uint32_t> max_attempts)
{
    plexus::node_options opts                = secured_opts(creds, eager, nullptr);
    opts.reconnect.max_attempts              = max_attempts;
    opts.liveliness.session_teardown_timeout = silence_limit;
    return opts;
}

// The dialer is eager and the listener lazy, so the pair holds one session.
struct breaking_pair
{
    breaking_pair(std::int32_t breaks, std::chrono::nanoseconds silence_limit, std::optional<std::uint32_t> max_attempts = std::nullopt)
            : bus()
            , ex(bus)
            , inner_a(ex, bus)
            , inner_b(ex, bus)
            , transport_a(inner_a)
            , transport_b(inner_b)
            , disc({})
            , creds_a({make_key(0x0a), make_key(0x0b)}, make_key(0x0a))
            , creds_b({make_key(0x0a), make_key(0x0b)}, make_key(0x0b))
            , seen()
            , dialer(ex, disc, make_id(0x0a), transport_a, clocked_opts(creds_a, true, silence_limit, max_attempts))
            , listener(ex, disc, make_id(0x0b), transport_b, clocked_opts(creds_b, false, silence_limit, std::nullopt))
    {
        breaking_sends = breaks;
        dialer.add_observer(seen);
        dialer.listen({"inproc", "host-a:5000"});
        listener.listen({"inproc", "host-b:6000"});
        ex.drain();
    }

    template<typename Done>
    bool advance_until(Done done)
    {
        for(std::int32_t i = 0; i < 5000 && !done(); ++i)
        {
            test_clock::advance(1ms);
            ex.drain();
        }
        return done();
    }

    bool connected()
    {
        const auto there = dialer.peer(make_id(0x0b));
        return there && there->connected;
    }

    bool both_connected()
    {
        const auto here = listener.peer(make_id(0x0a));
        return connected() && here && here->connected;
    }

    std::uint32_t attempts()
    {
        const auto there = dialer.peer(make_id(0x0b));
        return there ? there->attempt_count : 0;
    }

    plexus::inproc::inproc_bus<test_clock> bus;
    plexus::inproc::inproc_executor<test_clock> ex;
    clock_transport inner_a;
    clock_transport inner_b;
    breaking_transport transport_a;
    breaking_transport transport_b;
    plexus::discovery::static_discovery disc;
    fake_credentials creds_a;
    fake_credentials creds_b;
    edge_trail seen;
    breaking_node dialer;
    breaking_node listener;
};

}

TEST_CASE("dropped session: a peer whose channel breaks at the first heartbeat is redialed and reported connected once", "[node][security]")
{
    const std::chrono::nanoseconds silence_limit = GENERATE(10s, 0s);
    CAPTURE(silence_limit);
    breaking_pair p{1, silence_limit};
    REQUIRE(breaking_sends == 0);

    CHECK_FALSE(p.connected());
    CHECK(p.attempts() == 1);
    CHECK(p.seen.edges.empty());

    CHECK(p.advance_until([&] { return p.both_connected(); }));
    CHECK(p.seen.edges == "connected ready ");
}

TEST_CASE("dropped session: a peer whose channel breaks at every first heartbeat is given up after the last redial", "[node][security]")
{
    breaking_pair p{100, 0s, 2};

    CHECK(p.advance_until([&] { return !p.seen.edges.empty(); }));
    p.advance_until([] { return false; });
    CHECK(p.seen.edges == "dead ");
    CHECK_FALSE(p.connected());
}

TEST_CASE("dropped session: a peer that is lost and whose next channel breaks at the first heartbeat is reported reconnected once", "[node][security]")
{
    breaking_pair p{0, 10s};
    REQUIRE(p.both_connected());
    REQUIRE(p.seen.edges == "connected ready ");

    breaking_sends = 2;
    REQUIRE(p.advance_until([] { return breaking_sends == 0; }));
    CHECK(p.advance_until([&] { return p.both_connected(); }));
    CHECK(p.seen.edges == "connected ready disconnected reconnected ready ");
}
