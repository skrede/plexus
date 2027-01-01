#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"

#include "plexus/io/observer.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>
#include <cstddef>
#include <algorithm>

using namespace node_psk_fixture;

namespace {

using plexus::io::lifecycle_edge;
using plexus::io::lifecycle_event;
using plexus::io::disconnect_cause;
using plexus::io::detail::drop_cause;

struct end_log final : plexus::io::observer
{
    void on_peer_lifecycle(const lifecycle_event &ev) override
    {
        seen.push_back(ev);
    }

    void on_drop(const plexus::io::detail::drop_event &ev) override
    {
        drops.push_back(ev.cause);
    }

    bool saw(lifecycle_edge edge) const
    {
        return std::ranges::find(seen, edge, &lifecycle_event::edge) != seen.end();
    }

    std::vector<lifecycle_event> seen;
    std::vector<drop_cause> drops;
};

// The last sealed frame that crossed, sent once more to the dialer with one bit of its tag changed.
template<typename Rig>
void corrupt_a_tag(Rig &rig)
{
    REQUIRE_FALSE(tapped().empty());
    std::vector<std::byte> frame = tapped().back();
    frame.back() ^= std::byte{1};
    auto *served = plexus::testing::inspect(rig.link.a).engine().sessions().directory().session_for(make_id(0x0b));
    REQUIRE(served != nullptr);
    rig.bus.enqueue(rig.bus.key_for(served->status().msg_peer().channel.remote_endpoint()), frame, 0);
}

}

TEST_CASE("psk node failed tag: a sealed frame whose tag fails ends the session as a protocol error and its dialer comes back", "[node][security][psk]")
{
    const psk_credentials creds = make_credentials(0x51);
    inproc_rig<sealed_inproc> rig{psk_opts(&creds), psk_opts(&creds)};
    end_log dialer;
    plexus::testing::inspect(rig.link.b).engine().observation().fanout().add(dialer);
    REQUIRE(poll_until(rig.ex, [&] { return rig.link.connected(); }));
    REQUIRE(delivers_marker(rig.link.a, rig.link.b, rig.ex));
    dialer.seen.clear();
    dialer.drops.clear();

    corrupt_a_tag(rig);
    REQUIRE(poll_until(rig.ex, [&] { return dialer.saw(lifecycle_edge::disconnected); }));
    CHECK(dialer.seen.front().cause == disconnect_cause::protocol_error);
    CHECK(std::ranges::count(dialer.drops, drop_cause::malformed) == 1);
    CHECK(std::ranges::count(rig.link.log_b.kinds, security_kind::stream_tamper_teardown) == 1);

    REQUIRE(poll_until(rig.ex, [&] { return dialer.saw(lifecycle_edge::reconnected); }));
    CHECK(delivers_marker(rig.link.a, rig.link.b, rig.ex));
    CHECK(std::ranges::count(dialer.seen, lifecycle_edge::disconnected, &lifecycle_event::edge) == 1);
    plexus::testing::inspect(rig.link.b).engine().observation().fanout().remove(dialer);
}
