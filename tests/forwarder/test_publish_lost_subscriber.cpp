#include "support/stall_policy.h"

#include "shm/common/coordinator_lanes.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/locality.h"
#include "plexus/io/priority.h"
#include "plexus/io/congestion.h"
#include "plexus/io/dispatch_hint.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/companion_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/upgrade_coordinator.h"

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/forward_splice.h"
#include "plexus/io/detail/topic_publisher.h"
#include "plexus/io/detail/egress_channel_traits.h"

#include "plexus/log/logger.h"

#include "plexus/topic_qos.h"
#include "plexus/wire_bytes.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/data_frame.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_template_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>
#include <catch2/generators/catch_generators_range.hpp>
#include <catch2/generators/catch_generators_adapters.hpp>

#include <span>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace {

using namespace plexus;

using plexus::testing::stall_hooks;
using plexus::testing::next_stall_key;
using plexus::testing::basic_stall_policy;

using bodies = std::vector<std::string>;

constexpr std::uint64_t k_type_id   = 7;
constexpr std::size_t k_subscribers = 4;

std::span<const std::byte> as_bytes(std::string_view s)
{
    return std::as_bytes(std::span{s});
}

std::string body_of(std::span<const std::byte> frame)
{
    const auto header = wire::decode_header(frame);
    if(!header || header->type != wire::msg_type::unidirectional)
        return {};
    const auto data = wire::decode_unidirectional(frame.subspan(wire::header_size));
    return data ? std::string{reinterpret_cast<const char *>(data->data.data()), data->data.size()} : std::string{};
}

bool is_switch(std::span<const std::byte> frame)
{
    const auto header = wire::decode_header(frame);
    return header && header->type == wire::msg_type::companion_switch;
}

// Runs the test's hook in place of one send, as a transport does whose channel breaks before send() returns.
class direct_channel : public stall_hooks
{
public:
    explicit direct_channel(io::endpoint remote)
            : m_got()
            , m_remote(std::move(remote))
            , m_on_send_cb()
    {
    }

    void send(std::span<const std::byte> frame)
    {
        if(std::string body = body_of(frame); !body.empty() || is_switch(frame))
            take(std::move(body));
    }

    void send_object(const io::object_carrier &)
    {
        take("object");
    }

    void break_next(plexus::detail::move_only_function<void()> hook)
    {
        m_on_send_cb = std::move(hook);
    }

    io::endpoint remote_endpoint() const
    {
        return m_remote;
    }

    const bodies &got() const noexcept
    {
        return m_got;
    }

private:
    bodies m_got;
    io::endpoint m_remote;
    plexus::detail::move_only_function<void()> m_on_send_cb;

    void take(std::string body)
    {
        if(auto hook = std::exchange(m_on_send_cb, nullptr))
            return hook();
        if(!body.empty())
            m_got.push_back(std::move(body));
    }
};

class banded_channel : public direct_channel
{
public:
    explicit banded_channel(io::endpoint remote)
            : direct_channel(std::move(remote))
            , m_key(next_stall_key())
            , m_last_size(0)
            , m_occupancy(0)
    {
    }

    using direct_channel::send;

    // Reads the frame once more after the hook, which may have removed the queue it came from.
    void send(const wire_bytes<> &frame)
    {
        direct_channel::send(static_cast<std::span<const std::byte>>(frame));
        m_last_size = frame.size();
    }

    void hold(std::size_t occupancy) noexcept
    {
        m_occupancy = occupancy;
    }

    std::size_t backpressured() const noexcept
    {
        return m_occupancy;
    }

    std::uint64_t scheduler_key() const noexcept
    {
        return m_key;
    }

private:
    std::uint64_t m_key;
    std::size_t m_last_size;
    std::size_t m_occupancy;
};

enum class path
{
    bytes,
    object,
    forwarded
};

template<typename Channel>
struct fan_rig
{
    using forwarder = io::message_forwarder<basic_stall_policy<Channel>>;

    explicit fan_rig(std::size_t subscribers, const topic_qos &qos = topic_qos{})
            : sink()
            , fwd(sink)
            , channels()
    {
        fwd.declare("t", qos, k_type_id);
        while(channels.size() < subscribers)
            join();
    }

    void join(io::endpoint remote = {"inproc", "peer"})
    {
        channels.push_back(std::make_unique<Channel>(std::move(remote)));
        REQUIRE(fwd.admission().attach_for_fanout(peer(channels.size() - 1), "t", k_type_id));
    }

    typename forwarder::peer peer(std::size_t n)
    {
        return {*channels[n], "peer-" + std::to_string(n)};
    }

    void lose(std::size_t n)
    {
        fwd.detach_all(peer(n));
    }

    void publish(std::string_view body, path by = path::bytes)
    {
        if(by == path::bytes)
            fwd.publisher().publish("t", as_bytes(body));
        else if(by == path::object)
            fwd.publisher().publish_object("t", io::object_carrier{0, k_type_id, nullptr, 0, 0, nullptr}, [body] { return as_bytes(body); });
        else
            forward(body);
    }

    void forward(std::string_view body)
    {
        const wire::frame_header header{.type = wire::msg_type::unidirectional, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = 0};
        const io::splice_buffer built{io::detail::frame_owned(header, {}, as_bytes(body), std::nullopt)};
        fwd.fan().fan_forwarded_buffer(wire::fqn_topic_hash("t"), nullptr, [&built]() -> const io::splice_buffer & { return built; });
    }

    log::null_logger sink;
    forwarder fwd;
    std::vector<std::unique_ptr<Channel>> channels;
};

// A rig whose first readers have answered the lane of its topic ready, bound to a coordinator as the engine binds it.
struct lane_rig : fan_rig<banded_channel>
{
    explicit lane_rig(std::size_t subscribers, std::size_t readers)
            : fan_rig(subscribers)
            , lane_bodies()
            , registry()
            , lanes(registry)
    {
        lanes.on_gate([](std::string_view) { return io::upgrade_mint<banded_channel>{std::make_unique<banded_channel>(io::endpoint{"shm", "t"}), [](std::size_t) { return true; }}; });
        lanes.on_lane_released(
                [this](banded_channel &lane)
                {
                    lane_bodies = lane.got();
                    fwd.forget_channel(lane);
                });
        lanes.set_topic_hint("t", io::dispatch_hint::frequent);
        lanes.on_local_publisher("t", true);
        fwd.egress().on_companion_route([this](std::string_view node, std::string_view fqn, std::size_t bytes) { return lanes.companion_for(node, fqn, bytes); });
        fwd.egress().on_companion({.event_cb = {}, .switch_cb = {}, .place_cb = {}, .offer_cb = {}, .lane_cb = [this](std::string_view fqn) { return lanes.lane_for(fqn); }});
        for(std::size_t n = 0; n < readers; ++n)
            plexus::testing::engage_demand(lanes, peer(n).node_name, "t", io::demand_role::publisher);
    }

    void lose_reader(std::size_t n)
    {
        lose(n);
        lanes.on_peer_dead(peer(n).node_name);
    }

    bodies lane_bodies;
    plexus::testing::co_host_registry registry;
    io::upgrade_coordinator<plexus::testing::co_host_registry, banded_channel> lanes;
};

bool holds(std::uint32_t set, std::size_t n)
{
    return ((set >> n) & 1u) != 0;
}

}

TEMPLATE_TEST_CASE("lost subscriber: a send that ends any of the sessions leaves every other subscriber one copy", "[forwarder][lost_subscriber]", direct_channel, banded_channel)
{
    const path by            = GENERATE(path::bytes, path::object, path::forwarded);
    const std::size_t broken = GENERATE(range(std::size_t{0}, k_subscribers));
    const std::uint32_t lost = GENERATE(range(0u, 1u << k_subscribers));
    CAPTURE(static_cast<int>(by), broken, lost);
    fan_rig<TestType> rig{k_subscribers};
    rig.channels[broken]->break_next(
            [&]
            {
                for(std::size_t n = 0; n < k_subscribers; ++n)
                    if(holds(lost, n))
                        rig.lose(n);
            });

    rig.publish("first", by);
    for(std::size_t n = 0; n < k_subscribers; ++n)
        CHECK(rig.channels[n]->got().size() == (n < broken || (n > broken && !holds(lost, n)) ? 1 : 0));

    rig.publish("second", by);
    for(std::size_t n = 0; n < k_subscribers; ++n)
        CHECK(rig.channels[n]->got().size() == (n < broken ? 1u : 0u) + (holds(lost, n) ? 0u : (n > broken ? 2u : 1u)));
}

TEMPLATE_TEST_CASE("lost subscriber: subscribers that join from inside the failing send get the message once", "[forwarder][lost_subscriber]", direct_channel, banded_channel)
{
    constexpr std::size_t k_joining = 16;
    const bool ends                 = GENERATE(true, false);
    fan_rig<TestType> rig{3};
    rig.channels[1]->break_next(
            [&]
            {
                if(ends)
                    rig.lose(1);
                for(std::size_t n = 0; n < k_joining; ++n)
                    rig.join();
            });

    rig.publish("only");
    REQUIRE(rig.channels.size() == 3 + k_joining);
    CHECK(rig.channels[1]->got().empty());
    for(std::size_t n = 0; n < rig.channels.size(); ++n)
        if(n != 1)
            CHECK(rig.channels[n]->got() == bodies{"only"});
}

TEMPLATE_TEST_CASE("lost subscriber: a publish from inside the failing send reaches every other subscriber once", "[forwarder][lost_subscriber]", direct_channel, banded_channel)
{
    const std::size_t broken = GENERATE(0, 1, 2);
    CAPTURE(broken);
    fan_rig<TestType> rig{3};
    rig.channels[broken]->break_next(
            [&]
            {
                rig.lose(broken);
                rig.publish("inner");
            });

    rig.publish("outer");
    for(std::size_t n = 0; n < 3; ++n)
        CHECK(rig.channels[n]->got() == (n == broken ? bodies{} : n < broken ? bodies{"outer", "inner"} : bodies{"inner", "outer"}));
}

TEST_CASE("lost subscriber: a drop names the transport of the subscriber whose send ended it", "[forwarder][lost_subscriber]")
{
    fan_rig<banded_channel> rig{0, topic_qos{.congestion = io::congestion::drop_oldest}};
    rig.join({"tcp", "127.0.0.1:0"});
    rig.join({"inproc", "peer"});
    std::vector<io::locality> reported;
    rig.fwd.egress().on_drop([&](const io::detail::drop_event &ev) { reported.push_back(ev.transport); });
    rig.channels[0]->hold(io::detail::k_low_water + 1);
    while(reported.empty())
        rig.publish("queued");
    REQUIRE(reported == std::vector{io::tier_of("tcp")});

    const std::size_t before = rig.channels[1]->got().size();
    rig.channels[0]->hold(0);
    rig.channels[0]->break_next([&] { rig.lose(0); });
    rig.publish("last");
    CHECK(rig.channels[0]->got().empty());
    CHECK(rig.channels[1]->got().size() == before + 1);
    CHECK(reported == std::vector{io::tier_of("tcp"), io::tier_of("tcp")});
}

TEST_CASE("lost subscriber: a lane is written once when a subscriber between its readers is lost", "[forwarder][lost_subscriber]")
{
    const std::size_t broken = GENERATE(0, 1, 2);
    CAPTURE(broken);
    banded_channel lane{{"shm", "t"}};
    fan_rig<banded_channel> rig{3};
    rig.fwd.egress().on_companion({.event_cb = {}, .switch_cb = {}, .place_cb = {}, .offer_cb = {}, .lane_cb = [&lane](std::string_view) { return &lane; }});
    rig.fwd.egress().on_companion_route([&](std::string_view node_name, std::string_view, std::size_t)
                                        { return io::lane_route<banded_channel>{node_name == rig.peer(broken).node_name ? nullptr : &lane, true, io::k_no_reader}; });
    rig.channels[broken]->break_next([&] { rig.lose(broken); });

    rig.publish("only");
    CHECK(lane.got() == bodies{"only"});
    for(const auto &channel : rig.channels)
        CHECK(channel->got().empty());
}

TEST_CASE("lost subscriber: a switch marker that ends its session is followed by no message to that subscriber", "[forwarder][lost_subscriber]")
{
    const std::size_t subscribers = GENERATE(1, 3);
    const std::size_t readers     = GENERATE_COPY(filter([subscribers](std::size_t n) { return n <= subscribers; }, values<std::size_t>({1, 2})));
    CAPTURE(subscribers, readers);
    lane_rig rig{subscribers, readers};
    rig.channels[0]->break_next([&] { rig.lose_reader(0); });

    rig.publish("only");
    CHECK(rig.channels[0]->got().empty());
    for(std::size_t n = 1; n < subscribers; ++n)
        CHECK(rig.channels[n]->got() == (n < readers ? bodies{} : bodies{"only"}));
    CHECK((rig.lanes.lane_for("t") != nullptr) == (readers == 2));
    if(readers == 2)
        rig.lose_reader(1);
    CHECK(rig.lane_bodies == (readers == 2 ? bodies{"only"} : bodies{}));
}
