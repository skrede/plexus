#include "slot_channel.h"
#include "session_wait_fixture.h"
#include "slot_rebuild_fixture.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/dispatch_hint.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/companion_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/liveliness_options.h"
#include "plexus/io/peer_report_emitter.h"

#include "plexus/io/detail/session_slot.h"

#include "plexus/graph/topic_record.h"
#include "plexus/graph/std_map_topic_storage.h"
#include "plexus/graph/vector_graph_change_log.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/rpc_status.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/log/logger.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <deque>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace io   = plexus::io;
namespace wire = plexus::wire;

using plexus::node_id;
using plexus::testing::race_policy;
using plexus::testing::slot_channel;
using plexus::testing::channel_probe;
using plexus::testing::race_executor;

namespace {

const node_id k_first{std::byte{0x0b}};
const node_id k_second{std::byte{0x0c}};
const node_id k_third{std::byte{0x0d}};

std::vector<std::byte> frame_of(wire::msg_type type, const std::vector<std::byte> &payload)
{
    return wire::encode_frame({.type = type, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = payload.size()}, payload);
}

std::vector<std::byte> request_of(const node_id &id)
{
    const wire::handshake_request req{.id                       = id,
                                      .version_major            = 1,
                                      .version_minor            = 0,
                                      .compatible_version_major = 1,
                                      .compatible_version_minor = 0,
                                      .protocol_version         = wire::k_protocol_version,
                                      .fingerprint              = 0,
                                      .key_id                   = {},
                                      .own_nonce                = {},
                                      .cipher_offer             = 0,
                                      .chosen_cipher            = 0,
                                      .proof                    = {}};
    return frame_of(wire::msg_type::handshake_req, wire::encode_handshake_request(req));
}

std::vector<std::byte> subscribe_to(std::string_view fqn)
{
    return frame_of(wire::msg_type::subscribe,
                    wire::encode_subscribe_request(
                            {.fqn = std::string{fqn}, .type_name = {}, .topic_hash = wire::fqn_topic_hash(fqn), .type_hash = 0, .source = wire::endpoint_source_type::publisher}));
}

struct accepting_transport : plexus::testing::dial_transport
{
    using accepted_fn = plexus::detail::move_only_function<void(std::unique_ptr<slot_channel>)>;

    void on_accepted(accepted_fn cb)
    {
        on_accepted_cb = std::move(cb);
    }

    accepted_fn on_accepted_cb;
};

struct edge_log final : io::observer
{
    std::vector<std::string> edges;

    void on_peer_connected(const node_id &id, std::string_view, io::peer_kind) override
    {
        note(id, "up");
    }

    void on_peer_disconnected(const node_id &id, std::string_view, io::peer_kind) override
    {
        note(id, "down");
    }

private:
    void note(const node_id &id, std::string edge)
    {
        if(id == k_second)
            edges.push_back(std::move(edge));
    }
};

using relay_engine = io::routing_engine<race_policy, accepting_transport, std::chrono::steady_clock, io::std_map_peer_storage, plexus::graph::std_map_topic_storage,
                                        io::default_liveliness_storage, plexus::graph::vector_graph_change_log, io::peer_report_emitter>;

// A relay that accepts its peers; the send that breaks a peer's channel ends its session before it returns.
struct relay_rig
{
    relay_rig()
            : executor()
            , logger()
            , probes()
            , log()
            , transport()
            , engine(transport, executor, plexus::testing::responder_cfg(nullptr), std::chrono::seconds(1), {std::chrono::milliseconds(10), std::chrono::milliseconds(100)}, 1, logger)
    {
        engine.observation().fanout().add(log);
    }

    io::peer_session<race_policy> &accept(const node_id &id, std::int32_t fail_send)
    {
        probes.emplace_back().fail_send = fail_send;
        transport.on_accepted_cb(std::make_unique<slot_channel>(executor, probes.back()));
        auto &session = *engine.sessions().directory().session_for(io::detail::inbound_slot_id(probes.size()));
        session.intake().receive(request_of(id));
        return session;
    }

    void declare(const std::string &topic)
    {
        engine.messages().declare(topic, {});
    }

    void call_then_declare(const node_id &peer, std::int32_t topics)
    {
        engine.call(peer, "rpc", {},
                    [this, topics](wire::rpc_status status, std::span<const std::byte>)
                    {
                        CHECK(status == wire::rpc_status::peer_disconnected);
                        for(std::int32_t i = 0; i < topics; ++i)
                            declare("declared/after/the/loss/" + std::to_string(i));
                    });
    }

    void break_send_after_heartbeat(std::size_t peer)
    {
        probes.at(peer).fail_send = probes.at(peer).sends + 2;
    }

    std::vector<std::string> topics_of(const node_id &id) const
    {
        std::vector<std::string> topics;
        engine.awareness().routes().topics().for_each(
                [&](const plexus::graph::topic_record &rec)
                {
                    if(rec.node == id)
                        topics.emplace_back(rec.fqn);
                });
        return topics;
    }

    race_executor executor;
    plexus::log::null_logger logger;
    std::deque<channel_probe> probes;
    edge_log log;
    accepting_transport transport;
    relay_engine engine;
};

}

TEST_CASE("engine_lost_session a peer whose session ends while the relay replays its reports is neither reported nor announced", "[io][engine_lost_session]")
{
    relay_rig rig;
    rig.accept(k_first, 0);
    REQUIRE(rig.engine.awareness().relay().reports(k_first));
    const std::int32_t sent = rig.probes.at(0).sends;
    rig.accept(k_second, 2);

    REQUIRE(rig.probes.at(1).closed);
    REQUIRE(rig.probes.at(1).sends == 2);
    CHECK_FALSE(rig.engine.awareness().relay().reports(k_second));
    CHECK(rig.probes.at(0).sends == sent);
    rig.executor.run_posted();
    CHECK(rig.log.edges.empty());
}

TEST_CASE("engine_lost_session a subscribe whose response ends the session leaves no topic of that peer", "[io][engine_lost_session]")
{
    relay_rig rig;
    auto &session = rig.accept(k_first, 0);
    session.intake().receive(subscribe_to("kept/topic"));
    REQUIRE(rig.topics_of(k_first) == std::vector<std::string>{"kept/topic"});

    rig.probes.at(0).fail_send = rig.probes.at(0).sends + 1;
    session.intake().receive(subscribe_to("lost/topic"));

    REQUIRE(rig.probes.at(0).closed);
    CHECK(rig.topics_of(k_first).empty());
}

TEST_CASE("engine_lost_session two peers lost to one refresh of the reports leave no report behind", "[io][engine_lost_session]")
{
    relay_rig rig;
    for(const node_id &id : {k_first, k_second, k_third})
        rig.accept(id, 0);
    REQUIRE(rig.engine.awareness().relay().reported_count() == 3);
    // After its heartbeat each of the two gets a report: the second peer the refresh of the first's row, which ends its
    // session, and the first peer the withdrawal that follows, which ends its own.
    rig.break_send_after_heartbeat(0);
    rig.break_send_after_heartbeat(1);
    const std::int32_t sent = rig.probes.at(2).sends;
    rig.engine.sweep().tick();

    REQUIRE(rig.probes.at(0).closed);
    REQUIRE(rig.probes.at(1).closed);
    CHECK_FALSE(rig.engine.awareness().relay().reports(k_first));
    CHECK_FALSE(rig.engine.awareness().relay().reports(k_second));
    CHECK(rig.engine.awareness().relay().reports(k_third));
    // Its heartbeat and the two withdrawals: a refresh that came after the first peer's withdrawal would revive it.
    CHECK(rig.probes.at(2).sends == sent + 3);
}

TEST_CASE("engine_lost_session two peers lost to one replay of the reports end the replay", "[io][engine_lost_session]")
{
    relay_rig rig;
    for(const node_id &id : {k_first, k_second, k_third})
        rig.accept(id, 0);
    // The first peer's next session breaks at the second report replayed to it, the third peer's, and the withdrawal that
    // follows breaks the third peer's own session.
    rig.probes.at(2).fail_send = rig.probes.at(2).sends + 1;
    rig.accept(k_first, 3);

    REQUIRE(rig.probes.at(2).closed);
    REQUIRE(rig.probes.at(3).closed);
    CHECK(rig.probes.at(3).sends == 3);
    CHECK_FALSE(rig.engine.awareness().relay().reports(k_first));
    CHECK(rig.engine.awareness().relay().reports(k_second));
    CHECK_FALSE(rig.engine.awareness().relay().reports(k_third));
}

TEST_CASE("engine_lost_session topics declared as a declaration ends a session reach the other peers with it", "[io][engine_lost_session]")
{
    relay_rig rig;
    rig.accept(k_first, 0);
    rig.accept(k_second, 0);
    rig.call_then_declare(k_first, 8);
    rig.probes.at(0).fail_send = rig.probes.at(0).sends + 1;
    const std::int32_t sent    = rig.probes.at(1).sends;
    rig.declare("declared/first");

    REQUIRE(rig.probes.at(0).closed);
    // The withdrawal of the lost peer and the nine declarations.
    CHECK(rig.probes.at(1).sends == sent + 10);
}

TEST_CASE("engine_lost_session topics declared as the replay of the declarations ends a session are kept for the next one", "[io][engine_lost_session]")
{
    relay_rig rig;
    rig.declare("declared/first");
    rig.declare("declared/second");
    rig.call_then_declare(k_second, 8);
    rig.accept(k_second, 2);
    REQUIRE(rig.probes.at(0).closed);
    REQUIRE(rig.probes.at(0).sends == 2);

    rig.accept(k_first, 0);
    // The response and the ten declarations.
    CHECK(rig.probes.at(1).sends == 11);
}

TEST_CASE("engine_lost_session a lane minted for two waiting peers outlives the one its offer loses and no more", "[io][engine_lost_session]")
{
    relay_rig rig;
    channel_probe lane;
    std::int32_t mints = 0;
    auto &lanes        = rig.engine.upgrade().coordinator();
    lanes.on_policy([](bool, io::dispatch_hint) { return true; });
    lanes.on_gate(
            [&](std::string_view) -> io::upgrade_mint<slot_channel>
            {
                if(++mints <= 2)
                    return io::upgrade_mint<slot_channel>{io::fallback_reason::transient};
                return io::upgrade_mint<slot_channel>{std::make_unique<slot_channel>(rig.executor, lane), [](std::size_t) { return true; }};
            });
    lanes.on_local_publisher("t", true);
    rig.accept(k_first, 0).intake().receive(subscribe_to("t"));
    auto &second = rig.accept(k_second, 0);
    second.intake().receive(subscribe_to("t"));
    REQUIRE(mints == 2);

    rig.probes.at(0).fail_send = rig.probes.at(0).sends + 1;
    lanes.on_retry_due();
    REQUIRE(rig.probes.at(0).closed);
    CHECK(mints == 3);
    CHECK(lanes.offer_for(io::node_name_of(k_second), "t") == io::companion_event::offered);
    CHECK(lane.events.empty());

    second.tear_down();
    CHECK(lanes.lane_for("t") == nullptr);
    CHECK(lane.events == std::vector<std::string>{"destroyed"});
}
