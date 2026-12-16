// The mixed-version oracle: proof that an encoded peer_report frame is structurally
// unparseable-as-direct by the REAL parser of a router with the pre-peer_report consumer set, not a
// simulation of it.
//
// The harness is a BARE frame_router carrying ONLY the pre-peer_report consumer set, hand-registered
// — deliberately NOT register_session_consumers, so the always-compiled peer_report consumer that
// function installs never reaches it and this oracle keeps proving the behavior of a router with no
// peer_report consumer registered. A 0x0E frame therefore fires no consumer and is warn-dropped whole
// (at the default arm, or as an unregistered-consumer drop once the dispatch arm exists), producing
// no peer and leaving the session healthy. A genuinely-unknown type (0x7F) permanently pins the
// default warn-drop arm. The magic gate is proven directly: decode_announcement over the same bytes
// is nullopt.

#include "plexus/io/frame_router.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/heartbeat.h"
#include "plexus/wire/frame_codec.h"
#include "plexus/wire/peer_report.h"
#include "plexus/wire/announcement.h"

#include "plexus/log/logger.h"

#include "plexus/node_id.h"

#include <catch2/catch_test_macros.hpp>

#include <set>
#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <string_view>

using plexus::node_id;
namespace wire = plexus::wire;

namespace {

// warn() bumps a counter — proves the warn-and-drop seam fired without coupling to the message text.
struct counting_logger final : plexus::log::logger
{
    counting_logger()
            : drops(0)
    {
    }

    void warn(std::string_view) override
    {
        ++drops;
    }

    std::size_t drops;
};

// Records which msg_type each fired consumer carried, so the oracle asserts on the EXACT set of
// consumers that ran (empty == no peer produced), not merely on the absence of a crash.
struct fired_set
{
    std::set<wire::msg_type> types;

    plexus::io::frame_router::consumer record(wire::msg_type t)
    {
        return [this, t](std::span<const std::byte>) { types.insert(t); };
    }
};

// The pre-peer_report consumer set, hand-registered: the surface of a node with NO peer_report
// consumer, intentionally installed WITHOUT register_session_consumers so a consumer installed
// through that function cannot reach here.
void register_pre_peer_report_consumers(plexus::io::frame_router &router, fired_set &fired)
{
    router.control().on_subscribe(fired.record(wire::msg_type::subscribe));
    router.control().on_fetch_latched(fired.record(wire::msg_type::fetch_latched));
    router.control().on_unsubscribe(fired.record(wire::msg_type::unsubscribe));
    router.control().on_subscribe_response(fired.record(wire::msg_type::subscribe_response));
    router.on_rpc_request(fired.record(wire::msg_type::rpc_request));
    router.on_rpc_response(fired.record(wire::msg_type::rpc_response));
    router.on_handshake_req(fired.record(wire::msg_type::handshake_req));
    router.on_handshake_resp(fired.record(wire::msg_type::handshake_resp));
    router.on_heartbeat(fired.record(wire::msg_type::heartbeat));
    router.control().on_declare(fired.record(wire::msg_type::declare));
    router.on_unidirectional([&fired](const wire::frame_header &, std::span<const std::byte>) { fired.types.insert(wire::msg_type::unidirectional); });
}

node_id make_origin()
{
    node_id id{};
    for(std::size_t i = 0; i < id.size(); ++i)
        id[i] = static_cast<std::byte>(0xB0 + i);
    return id;
}

std::vector<std::byte> make_peer_report_payload()
{
    wire::peer_report pr;
    pr.origin          = make_origin();
    pr.origin_universe = 0x11223344u;
    pr.hop             = 1;
    pr.seq             = 42;
    pr.flags           = wire::k_peer_report_consent_flag | wire::k_peer_report_topics_flag;
    pr.topics          = {wire::topic_declaration{.topic_hash = 7, .type_id = 9, .fqn = "sensor/imu", .type_name = "geometry/Pose", .state = wire::type_state::declared}};
    return wire::encode_peer_report(pr);
}

std::vector<std::byte> frame_of(wire::msg_type type, std::span<const std::byte> payload)
{
    wire::frame_header hdr{.type = type, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = payload.size()};
    return wire::encode_frame(hdr, payload);
}

}

TEST_CASE("peer_report oracle: a 0x0E frame fires no consumer and produces no peer against a router without the peer_report consumer", "[integration][peer_report][oracle]")
{
    counting_logger sink;
    plexus::io::frame_router router{sink};
    fired_set fired;
    register_pre_peer_report_consumers(router, fired);

    // Control: the harness genuinely dispatches — a declare frame fires exactly its consumer. Without
    // this, "no consumer fired" for 0x0E could pass on a dead harness.
    router.route(frame_of(wire::msg_type::declare, std::vector<std::byte>{}));
    REQUIRE(fired.types == std::set<wire::msg_type>{wire::msg_type::declare});
    fired.types.clear();

    const auto payload      = make_peer_report_payload();
    const auto drops_before = sink.drops;
    router.route(frame_of(wire::msg_type::peer_report, payload));

    REQUIRE(fired.types.empty());            // no consumer ran: no peer produced
    REQUIRE(sink.drops == drops_before + 1); // the frame was warn-dropped whole
}

TEST_CASE("peer_report oracle: the peer_report bytes fail the announcement magic gate", "[integration][peer_report][oracle]")
{
    const auto payload = make_peer_report_payload();
    REQUIRE(!wire::decode_announcement(payload).has_value());
}

TEST_CASE("peer_report oracle: a decline-flagged heartbeat decodes-and-ignores against a router without the peer_report consumer", "[integration][peer_report][oracle]")
{
    counting_logger sink;
    plexus::io::frame_router router{sink};
    fired_set fired;
    register_pre_peer_report_consumers(router, fired);

    // Control: the harness genuinely dispatches before we assert the decline arm is benign.
    router.route(frame_of(wire::msg_type::declare, std::vector<std::byte>{}));
    REQUIRE(fired.types == std::set<wire::msg_type>{wire::msg_type::declare});
    fired.types.clear();

    wire::heartbeat hb;
    hb.reserved |= wire::k_heartbeat_relay_decline_flag;
    const auto payload      = wire::encode_heartbeat(hb);
    const auto drops_before = sink.drops;
    router.route(frame_of(wire::msg_type::heartbeat, payload));

    REQUIRE(fired.types == std::set<wire::msg_type>{wire::msg_type::heartbeat}); // heartbeat consumer ran
    REQUIRE(sink.drops == drops_before);                                         // no warn/drop: session healthy

    // A decoder that accepts unknown flag bits reads the reserved byte and ignores the decline bit —
    // the struct round-trips.
    const auto decoded = wire::decode_heartbeat(payload);
    REQUIRE(decoded.has_value());
    REQUIRE((decoded->reserved & wire::k_heartbeat_relay_decline_flag) != 0);
}

TEST_CASE("peer_report oracle: a genuinely-unknown type warn-drops at the default arm", "[integration][peer_report][oracle]")
{
    counting_logger sink;
    plexus::io::frame_router router{sink};
    fired_set fired;
    register_pre_peer_report_consumers(router, fired);

    // 0x7F has no assigned verb, so it reaches the default: arm — a permanent pin on the
    // unknown-verb warn-drop, held far from the assignment frontier and durable independent of the
    // now-handled status of any lower value.
    const auto unknown      = static_cast<wire::msg_type>(0x7F);
    const auto drops_before = sink.drops;
    router.route(frame_of(unknown, std::vector<std::byte>{}));

    REQUIRE(fired.types.empty());
    REQUIRE(sink.drops == drops_before + 1);
}
