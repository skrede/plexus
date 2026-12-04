#include "test_recording_channel_common.h"

#include "plexus/io/security_event.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

using namespace recording_channel_fixture;

namespace {

struct security_lower : test_lower
{
    plexus::detail::move_only_function<void(const plexus::io::security_event &)> m_on_security_cb;

    security_lower()
            : test_lower()
            , m_on_security_cb()
    {
    }

    void on_security(plexus::detail::move_only_function<void(const plexus::io::security_event &)> cb)
    {
        m_on_security_cb = std::move(cb);
    }

    void raise_security(const plexus::io::security_event &ev)
    {
        if(m_on_security_cb)
            m_on_security_cb(ev);
    }
};

}

TEST_CASE("recording_channel forwards send bytes verbatim and taps the OUT frame", "[recording_channel][wire]")
{
    auto lower_owned = std::make_unique<test_lower>();
    auto &lower      = *lower_owned;
    recording_channel<test_lower> ch{std::move(lower_owned)};

    std::vector<std::tuple<wire_direction, std::uint64_t, std::vector<std::byte>>> taps;
    ch.on_wire([&](wire_direction dir, std::uint64_t seq, std::span<const std::byte> b) { taps.emplace_back(dir, seq, std::vector<std::byte>(b.begin(), b.end())); });

    const auto frame = blob(0x10, 64);
    ch.send(std::span<const std::byte>{frame});

    REQUIRE(lower.m_sent == frame);
    REQUIRE(taps.size() == 1);
    REQUIRE(std::get<0>(taps[0]) == wire_direction::out);
    REQUIRE(std::get<1>(taps[0]) == 0u);
    REQUIRE(std::get<2>(taps[0]) == frame);
}

TEST_CASE("recording_channel re-emits inbound bytes verbatim and taps the IN frame", "[recording_channel][wire]")
{
    auto lower_owned = std::make_unique<test_lower>();
    auto &lower      = *lower_owned;
    recording_channel<test_lower> ch{std::move(lower_owned)};

    std::vector<std::tuple<wire_direction, std::uint64_t, std::vector<std::byte>>> taps;
    ch.on_wire([&](wire_direction dir, std::uint64_t seq, std::span<const std::byte> b) { taps.emplace_back(dir, seq, std::vector<std::byte>(b.begin(), b.end())); });

    std::vector<std::byte> upward;
    ch.on_data([&](std::span<const std::byte> b) { upward.assign(b.begin(), b.end()); });

    const auto frame = blob(0xA0, 48);
    lower.feed(std::span<const std::byte>{frame});

    REQUIRE(upward == frame);
    REQUIRE(taps.size() == 1);
    REQUIRE(std::get<0>(taps[0]) == wire_direction::in);
    REQUIRE(std::get<1>(taps[0]) == 0u);
    REQUIRE(std::get<2>(taps[0]) == frame);
}

TEST_CASE("recording_channel with no tap installed never fires the edge", "[recording_channel][wire]")
{
    auto lower_owned = std::make_unique<test_lower>();
    auto &lower      = *lower_owned;
    recording_channel<test_lower> ch{std::move(lower_owned)};

    std::vector<std::byte> upward;
    ch.on_data([&](std::span<const std::byte> b) { upward.assign(b.begin(), b.end()); });

    const auto frame = blob(0x01, 16);
    ch.send(std::span<const std::byte>{frame});
    lower.feed(std::span<const std::byte>{frame});

    REQUIRE(lower.m_sent == frame);
    REQUIRE(upward == frame);
}

TEST_CASE("recording_channel reports its lower channel's write queue capacity", "[recording_channel][wire]")
{
    recording_channel<test_lower> ch{std::make_unique<test_lower>()};

    REQUIRE(ch.write_queue_capacity() == 7u);
}

TEST_CASE("recording_channel forwards its lower channel's security events", "[recording_channel][wire]")
{
    auto lower_owned = std::make_unique<security_lower>();
    auto &lower      = *lower_owned;
    recording_channel<security_lower> ch{std::move(lower_owned)};

    std::vector<plexus::io::security_event> seen;
    ch.on_security([&](const plexus::io::security_event &ev) { seen.push_back(ev); });
    const plexus::io::security_event raised{.kind = plexus::io::security_kind::rekey, .peer = make_node(0x0b), .cause = plexus::io::security_cause::none};
    lower.raise_security(raised);

    REQUIRE(seen.size() == 1);
    REQUIRE(seen[0].kind == raised.kind);
    REQUIRE(seen[0].peer == raised.peer);
    REQUIRE(seen[0].cause == raised.cause);
}
