// The relay's report-emission gate, host-side over a real openpty serial sessions. A serial-attached origin
// declares a topic-with-type that folds over the REAL serial wire into the relay's topic table; the relay
// lifts the handshake-proven identity + folded topics through its production report emitter (real emitter +
// wire codec) into a peer_report, and a kill-origin drop emits the matching withdrawal. This TU covers the
// relay's real-wire lift and report/withdrawal EMISSION; the downstream ingestion + enumeration of that
// report ACROSS a second live transport is covered end-to-end by the two-live-transport acceptance, so no
// report is hand-delivered here. Looped in-body; the ctest invocation is re-run >=3 process runs (the
// serial-claim discipline).

#include "test_serial_common.h"

#include "plexus/io/report_options.h"
#include "plexus/io/peer_report_emitter.h"

#include "plexus/discovery/universe.h"

#include "plexus/graph/topic_type_table.h"

#include "plexus/wire/peer_report.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>

using namespace serial_fixture;

namespace graph = plexus::graph;
namespace wire  = plexus::wire;
using plexus::node_id;
using graph::topic_type_table;
using plexus::io::make_report_ctx;
using plexus::io::report_options;
using plexus::io::peer_report_emitter;

namespace {

const wire::topic_declaration *topic_named(const std::vector<wire::topic_declaration> &topics, std::string_view fqn)
{
    const auto it = std::find_if(topics.begin(), topics.end(), [&](const auto &t) { return t.fqn == fqn; });
    return it == topics.end() ? nullptr : &*it;
}

wire::peer_report decoded(const std::optional<std::vector<std::byte>> &encoded)
{
    REQUIRE(encoded.has_value());
    const auto report = wire::decode_peer_report(*encoded);
    REQUIRE(report.has_value());
    return *report;
}

void record_withdrawal(peer_report_emitter &emitter, const node_id &origin, std::optional<std::vector<std::byte>> &withdrawn)
{
    emitter.withdraw(origin, [&](const wire::peer_report &pr) { withdrawn = wire::encode_peer_report(pr); });
}

// The relay's topic table, folded from the topic edges its receive consumers attribute to the handshake-proven origin.
struct topic_fold
{
    topic_type_table table;
    bool folded;

    explicit topic_fold(serial_msg_fwd &relay_messages)
            : folded(false)
    {
        relay_messages.hooks().on_topic_edge(
                [this](const graph::topic_edge &e)
                {
                    table.upsert(e);
                    folded = true;
                });
    }
};

}

TEST_CASE("a relay lifts a serial-attached origin's real-wire declaration into a peer_report and withdraws it on kill-origin, looped", "[integration][serial][relay][e2e]")
{
    constexpr int k_runs = 5;

    for(int run = 0; run < k_runs; ++run)
    {
        session_pair sessions{"relay", "origin"};
        serial_session &origin = sessions.dialer;
        serial_session &relay  = sessions.listener;

        // The origin's declaration folds over the REAL serial wire into the relay's topic table.
        topic_fold fold{sessions.listener_messages};
        sessions.dialer_messages.declare("sensor/temp", plexus::topic_qos{}, std::optional<std::uint64_t>{42}, false, "Temp");
        sessions.start();
        plexus::testing::pump_until(sessions.io, [&] { return origin.status().is_complete() && relay.status().is_complete() && fold.folded; }, k_pump_bound);
        REQUIRE(origin.status().is_complete());
        REQUIRE(relay.status().is_complete());
        REQUIRE(fold.folded);

        // The production emitter + wire codec lift the proven identity and folded topics: nothing is hand-stitched.
        const node_id origin_id = relay.status().peer_identity();
        peer_report_emitter emitter;
        std::optional<std::vector<std::byte>> asserted;
        emitter.note_origin(make_report_ctx(report_options{}), origin_id, plexus::discovery::k_default_universe, fold.table,
                            [&](const wire::peer_report &pr) { asserted = wire::encode_peer_report(pr); });
        const auto reported = decoded(asserted);
        REQUIRE(reported.origin == origin_id);
        const auto *topic = topic_named(reported.topics, "sensor/temp");
        REQUIRE(topic != nullptr);
        REQUIRE(topic->type_name == "Temp");

        // Killing the origin drops the live serial path: the relay withdraws the origin downstream.
        std::optional<std::vector<std::byte>> withdrawn;
        plexus::testing::inspect(relay).hooks().on_transport_drop([&](pio::io_error) { record_withdrawal(emitter, origin_id, withdrawn); });
        sessions.dialer_ctx.channel->close();
        plexus::testing::pump_until(sessions.io, [&] { return withdrawn.has_value(); }, k_pump_bound);
        const auto retired = decoded(withdrawn);
        REQUIRE(retired.origin == origin_id);
    }
}
