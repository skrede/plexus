#include "slot_channel.h"
#include "session_wait_fixture.h"
#include "slot_rebuild_fixture.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/liveliness_options.h"
#include "plexus/io/peer_report_emitter.h"

#include "plexus/io/detail/session_slot.h"

#include "plexus/graph/topic_record.h"
#include "plexus/graph/std_map_topic_storage.h"
#include "plexus/graph/vector_graph_change_log.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/log/logger.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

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
