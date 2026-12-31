#include "test_seal_channel.h"
#include "node_security_common.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/node_options.h"
#include "plexus/executor_verbs.h"

#include "plexus/io/io_error.h"
#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/decorating_transport.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_timer.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/detail/compat.h"

#include "plexus/testing/test_clock.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_template_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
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

// The next message sent on any channel breaks that channel, which reports it before the send returns.
bool next_message_breaks = false;

bool is_message(std::span<const std::byte> frame)
{
    const auto header = plexus::wire::decode_header(frame);
    return header && header->type == plexus::wire::msg_type::unidirectional;
}

template<typename Inner>
class breaking_channel : public test_seal_channel<Inner>
{
public:
    using test_seal_channel<Inner>::test_seal_channel;

    void send(std::span<const std::byte> bytes)
    {
        if(!is_message(bytes) || !std::exchange(next_message_breaks, false))
            return test_seal_channel<Inner>::send(bytes);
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

// Reports its occupancy, so a publish goes through a queue per peer.
template<typename Inner>
class banded_breaking_channel : public breaking_channel<Inner>
{
public:
    explicit banded_breaking_channel(std::unique_ptr<Inner> inner)
            : breaking_channel<Inner>(std::move(inner))
            , m_key(next_key())
    {
    }

    std::size_t backpressured() const noexcept
    {
        return 0;
    }

    std::uint64_t scheduler_key() const noexcept
    {
        return m_key;
    }

private:
    std::uint64_t m_key;

    static std::uint64_t next_key() noexcept
    {
        static std::uint64_t counter = 0;
        return ++counter;
    }
};

using clock_transport = plexus::inproc::inproc_transport<test_clock>;

struct direct
{
    using transport = plexus::io::decorating_transport<clock_transport, clock_policy, breaking_channel>;
    using node      = plexus::node<plexus::io::decorating_policy<clock_policy, breaking_channel>, transport>;
};

struct banded
{
    using transport = plexus::io::decorating_transport<clock_transport, clock_policy, banded_breaking_channel>;
    using node      = plexus::node<plexus::io::decorating_policy<clock_policy, banded_breaking_channel>, transport>;
};

template<typename Kind>
struct member
{
    member(plexus::inproc::inproc_bus<test_clock> &bus, plexus::inproc::inproc_executor<test_clock> &ex, plexus::discovery::static_discovery &disc, std::uint8_t seed)
            : inner(ex, bus)
            , transport(inner)
            , address{"inproc", "host-" + std::to_string(seed) + ":5000"}
            , creds({make_key(1), make_key(2), make_key(3), make_key(4)}, make_key(seed))
            , node(ex, disc, make_id(seed), transport, secured_opts(creds, false, nullptr))
    {
        node.listen(address);
    }

    clock_transport inner;
    typename Kind::transport transport;
    plexus::io::endpoint address;
    fake_credentials creds;
    typename Kind::node node;
};

struct session_kinds final : plexus::io::observer
{
    std::vector<plexus::io::peer_kind> connected;

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind kind) override
    {
        connected.push_back(kind);
    }
};

// One node publishes to three, over sessions that it either all dialed or all accepted.
template<typename Kind>
struct star
{
    explicit star(bool hub_dials)
            : bus()
            , ex(bus)
            , disc({})
            , hub(bus, ex, disc, 1)
            , spokes{{{bus, ex, disc, 2}, {bus, ex, disc, 3}, {bus, ex, disc, 4}}}
            , got{0, 0, 0}
            , sessions()
            , pub(hub.node, "t")
            , subs()
    {
        next_message_breaks = false;
        hub.node.add_observer(sessions);
        for(auto &spoke : spokes)
            hub_dials ? hub.node.dial(spoke.address) : spoke.node.dial(hub.address);
        advance(300ms);
        for(std::size_t n = 0; n < spokes.size(); ++n)
            subs.emplace_back(spokes[n].node, "t", [this, n](auto &&...) { ++got[n]; });
        advance(300ms);
    }

    void advance(std::chrono::milliseconds by)
    {
        for(auto passed = 0ms; passed < by; passed += 1ms)
        {
            test_clock::advance(1ms);
            ex.drain();
        }
    }

    std::array<std::int32_t, 3> publish()
    {
        const std::array<std::byte, 8> payload{};
        pub.publish(payload);
        ex.drain();
        std::array<std::int32_t, 3> counts = got;
        std::ranges::sort(counts);
        return counts;
    }

    plexus::inproc::inproc_bus<test_clock> bus;
    plexus::inproc::inproc_executor<test_clock> ex;
    plexus::discovery::static_discovery disc;
    member<Kind> hub;
    std::array<member<Kind>, 3> spokes;
    std::array<std::int32_t, 3> got;
    session_kinds sessions;
    plexus::publisher<> pub;
    std::vector<plexus::subscriber<>> subs;
};

}

TEMPLATE_TEST_CASE("lost subscriber: a session that breaks inside a publish costs no other peer its message", "[node][lost_subscriber]", direct, banded)
{
    const bool hub_dials = GENERATE(false, true);
    CAPTURE(hub_dials);
    star<TestType> s{hub_dials};
    REQUIRE(s.sessions.connected == std::vector(3, hub_dials ? plexus::io::peer_kind::dialed : plexus::io::peer_kind::accepted));
    REQUIRE(s.publish() == std::array{1, 1, 1});

    next_message_breaks = true;
    CHECK(s.publish() == std::array{1, 2, 2});
    CHECK_FALSE(next_message_breaks);

    s.advance(3000ms);
    CHECK(s.publish() == std::array{2, 3, 3});
}
