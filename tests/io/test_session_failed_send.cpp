#include "slot_channel.h"
#include "session_wait_fixture.h"
#include "slot_rebuild_fixture.h"

#include "plexus/io/routing_engine.h"
#include "plexus/io/lifecycle_event.h"

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/session_slot.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/log/logger.h"

#include "plexus/topic_qos.h"

#include "plexus/detail/compat.h"

#include "plexus/testing/inspect.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <deque>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>

using plexus::io::lifecycle_edge;
using plexus::io::detail::drop_cause;
using plexus::io::detail::inbound_slot_id;
using plexus::testing::k_claimed;
using plexus::testing::race_policy;
using plexus::testing::slot_channel;
using plexus::testing::channel_probe;
using plexus::testing::race_executor;
using plexus::testing::attach_request;
using plexus::testing::accepted_session;

namespace {

std::vector<std::byte> frame_of(plexus::wire::msg_type type, const std::vector<std::byte> &payload)
{
    return plexus::wire::encode_frame({.type = type, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = payload.size()}, payload);
}

plexus::wire::handshake_response accepting_response()
{
    return {.id                       = k_claimed,
            .version_major            = 1,
            .version_minor            = 0,
            .compatible_version_major = 1,
            .compatible_version_minor = 0,
            .protocol_version         = plexus::wire::k_protocol_version,
            .fingerprint              = 0,
            .key_id                   = {},
            .own_nonce                = {},
            .cipher_offer             = 0,
            .chosen_cipher            = 0,
            .proof                    = {},
            .status                   = plexus::wire::handshake_status::accepted};
}

std::vector<std::byte> plain_response()
{
    return frame_of(plexus::wire::msg_type::handshake_resp, plexus::wire::encode_handshake_response(accepting_response()));
}

std::vector<std::byte> secured_response()
{
    plexus::wire::handshake_response resp = accepting_response();
    resp.cipher_offer                     = plexus::wire::cipher_offer_bits::chacha20_poly1305;
    resp.chosen_cipher                    = plexus::wire::cipher_offer_bits::chacha20_poly1305;
    resp.key_id[0]                        = std::byte{0x01};
    return frame_of(plexus::wire::msg_type::handshake_resp, plexus::wire::encode_handshake_response(resp));
}

// Its drop hook tears the session down at once, as the slot of an accepted session does, and that of a dialed one whose
// redial is denied.
struct dropping_session : accepted_session
{
    dropping_session(bool secured, bool inbound, std::int32_t fail_send)
            : accepted_session(secured, true, inbound)
    {
        probe.fail_send = fail_send;
        plexus::testing::inspect(*session).hooks().on_transport_drop([this](plexus::io::io_error) { session->tear_down(); });
    }

    void demand(std::string_view fqn)
    {
        messages.demand().record(ctx.node_name, fqn);
    }

    void check_ended()
    {
        CHECK(probe.closed);
        CHECK(session->pending().closing());
        CHECK(session->pending().count() == 0);
        CHECK_FALSE(session->status().is_complete());
        CHECK(probe.sends == probe.fail_send);
    }
};

struct accepting_transport : plexus::testing::dial_transport
{
    using accepted_fn = plexus::detail::move_only_function<void(std::unique_ptr<slot_channel>)>;

    void on_accepted(accepted_fn cb)
    {
        on_accepted_cb = std::move(cb);
    }

    accepted_fn on_accepted_cb;
};

struct accepting_engine
{
    accepting_engine()
            : executor()
            , logger()
            , probes()
            , transport()
            , engine(transport, executor, plexus::testing::responder_cfg(nullptr), std::chrono::seconds(1), {std::chrono::milliseconds(10), std::chrono::milliseconds(100)}, 1, logger)
    {
    }

    // The nth accepted dialer claims the one identity.
    void claim(std::uint64_t nth, std::int32_t fail_send)
    {
        probes.emplace_back().fail_send = fail_send;
        transport.on_accepted_cb(std::make_unique<slot_channel>(executor, probes.back()));
        engine.sessions().directory().session_for(inbound_slot_id(nth))->intake().receive(attach_request(false));
        executor.run_posted();
    }

    race_executor executor;
    plexus::log::null_logger logger;
    std::deque<channel_probe> probes;
    accepting_transport transport;
    plexus::io::routing_engine<race_policy, accepting_transport> engine;
};

}

TEST_CASE("session_failed_send a dialer torn down because its first heartbeat failed reports no connection", "[io][session_failed_send]")
{
    dropping_session a{true, false, 2};
    a.demand("failed/topic");
    a.session->intake().receive(secured_response());

    CHECK(a.asked == 1);
    CHECK(a.edges.empty());
    a.check_ended();
}

TEST_CASE("session_failed_send a dialer that waits for its redial because its first heartbeat failed reports no connection", "[io][session_failed_send]")
{
    accepted_session a{true, true, false};
    a.messages.demand().record(a.ctx.node_name, "failed/topic");
    a.probe.fail_send = 2;
    a.session->intake().receive(secured_response());

    CHECK(a.probe.closed);
    CHECK(a.edges.empty());
    CHECK(a.probe.sends == 2);
    CHECK_FALSE(a.session->pending().closing());
    CHECK_FALSE(a.session->status().is_complete());
}

TEST_CASE("session_failed_send a dialer whose channel dropped during its handshake is not established by a later response", "[io][session_failed_send]")
{
    accepted_session a{false, true, false};
    a.probe.fail_send = 2;
    a.queue_expiry();
    a.run();
    REQUIRE(a.probe.closed);
    a.session->intake().receive(plain_response());

    CHECK(a.edges.empty());
    CHECK_FALSE(a.session->status().is_complete());
}

TEST_CASE("session_failed_send an accepted session torn down because its response failed does not ask to be admitted", "[io][session_failed_send]")
{
    dropping_session a{false, true, 1};
    a.claim(false);

    CHECK(a.asked == 0);
    CHECK(a.edges.empty());
    a.check_ended();
}

TEST_CASE("session_failed_send a secured accepted session torn down because its response failed awaits no confirmation", "[io][session_failed_send]")
{
    dropping_session a{true, true, 1};
    a.claim(true);

    CHECK(a.asked == 0);
    CHECK(a.edges.empty());
    a.check_ended();
}

TEST_CASE("session_failed_send a dialer torn down because its repeated request failed starts no further wait", "[io][session_failed_send]")
{
    dropping_session a{false, false, 2};
    a.queue_expiry();
    a.run();

    CHECK(a.edges.empty());
    a.check_ended();
}

TEST_CASE("session_failed_send a session torn down because a replayed subscribe failed replays no other", "[io][session_failed_send]")
{
    dropping_session a{false, true, 2};
    a.demand("failed/first");
    a.demand("failed/second");
    a.messages.declare("failed/declared", plexus::topic_qos{});
    a.claim(false);

    CHECK(a.edges == std::vector{lifecycle_edge::connected, lifecycle_edge::disconnected});
    a.check_ended();
    CHECK(a.messages.attach(a.session->status().msg_peer(), "failed/first"));
    CHECK(a.messages.attach(a.session->status().msg_peer(), "failed/second"));
}

TEST_CASE("session_failed_send a session torn down because a repeated subscribe failed repeats no other", "[io][session_failed_send]")
{
    dropping_session a{false, true, 4};
    a.demand("failed/first");
    a.demand("failed/second");
    a.claim(false);
    REQUIRE(a.probe.sends == 3);
    a.queue_expiry();
    a.run();

    CHECK(a.edges == std::vector{lifecycle_edge::connected, lifecycle_edge::disconnected});
    a.check_ended();
}

TEST_CASE("session_failed_send a topic subscribed while a repeated subscribe fails leaves the attempts of the others counted", "[io][session_failed_send]")
{
    accepted_session a{false, true};
    std::vector<std::uint64_t> settled;
    plexus::testing::inspect(*a.session).hooks().on_transport_drop([&a](plexus::io::io_error) { a.session->subscribe("failed/third"); });
    plexus::testing::inspect(*a.session).hooks().on_frame_dropped([&settled](const plexus::io::detail::drop_event &e) { settled.push_back(e.topic_hash); });
    a.messages.demand().record(a.ctx.node_name, "failed/first");
    a.messages.demand().record(a.ctx.node_name, "failed/second");
    a.probe.fail_send = 4;
    a.claim(false);

    for(std::int32_t expiries = 0; settled.empty() && expiries < 20; ++expiries)
    {
        a.queue_expiry();
        a.run();
    }
    CHECK(a.probe.closed);
    CHECK(settled == std::vector{plexus::wire::fqn_topic_hash("failed/first"), plexus::wire::fqn_topic_hash("failed/second")});
}

TEST_CASE("session_failed_send a session torn down because a declaration failed sends no other", "[io][session_failed_send]")
{
    dropping_session a{false, true, 2};
    a.messages.declare("failed/first", plexus::topic_qos{});
    a.messages.declare("failed/second", plexus::topic_qos{});
    a.claim(false);

    CHECK(a.edges == std::vector{lifecycle_edge::connected, lifecycle_edge::disconnected});
    a.check_ended();
}

TEST_CASE("session_failed_send a session torn down because a repeated declaration failed refuses the frame that prompted it", "[io][session_failed_send]")
{
    dropping_session a{false, true, 3};
    std::vector<drop_cause> drops;
    plexus::testing::inspect(*a.session).hooks().on_frame_dropped([&drops](const plexus::io::detail::drop_event &e) { drops.push_back(e.cause); });
    a.messages.declare("failed/declared", plexus::topic_qos{});
    a.claim(false);
    REQUIRE(a.session->status().is_complete());
    const plexus::wire::subscribe_request req{.fqn        = "failed/declared",
                                              .type_name  = {},
                                              .topic_hash = plexus::wire::fqn_topic_hash("failed/declared"),
                                              .type_hash  = 0,
                                              .source     = plexus::wire::endpoint_source_type::publisher};
    a.session->intake().receive(frame_of(plexus::wire::msg_type::subscribe, plexus::wire::encode_subscribe_request(req)));

    CHECK(drops == std::vector{drop_cause::unestablished});
    CHECK_FALSE(a.messages.registry().has_subscriber(req.topic_hash, *a.ctx.channel));
    a.check_ended();
}

TEST_CASE("session_failed_send a newcomer whose response failed leaves the peer's live session in place", "[io][session_failed_send]")
{
    accepting_engine rig;
    rig.claim(1, 0);
    REQUIRE(rig.engine.sessions().directory().is_connected(k_claimed));
    rig.claim(2, 1);

    CHECK(rig.probes.at(1).closed);
    CHECK_FALSE(rig.probes.at(0).closed);
    CHECK(rig.engine.sessions().directory().is_connected(k_claimed));
}
