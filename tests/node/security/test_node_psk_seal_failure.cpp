#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"

#include "crypto/test_seal_failure_common.h"

#include "plexus/publisher.h"
#include "plexus/subscriber.h"

#include "plexus/io/locality.h"
#include "plexus/io/observer.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <vector>
#include <cstddef>
#include <algorithm>

using namespace node_psk_fixture;
using seal_failure_fixture::refused_allocations;
using seal_failure_fixture::refused_allocations_scope;

namespace {

using plexus::io::detail::drop_cause;
using plexus::io::detail::drop_event;

struct drop_log final : plexus::io::observer
{
    std::vector<drop_event> drops;

    drop_log()
            : drops()
    {
    }

    void on_drop(const drop_event &event) override
    {
        drops.push_back(event);
    }

    bool saw_local_malformed() const
    {
        return std::ranges::any_of(drops, [](const drop_event &e) { return e.cause == drop_cause::malformed && e.transport == plexus::io::locality::local; });
    }
};

void publish_refused(plexus::publisher<> &pub)
{
    const auto before = refused_allocations();
    {
        refused_allocations_scope refused;
        pub.publish(k_marker);
    }
    REQUIRE(refused_allocations() > before);
}

}

TEST_CASE("psk node seal failure: a frame whose seal fails reaches the node's drop sink on the local tier", "[node][security][psk]")
{
    const psk_credentials creds = make_credentials(0x51);
    inproc_rig<sealed_inproc> rig{psk_opts(&creds), psk_opts(&creds)};
    drop_log dropped;
    plexus::testing::inspect(rig.link.a).engine().observation().fanout().add(dropped);
    std::vector<std::byte> got;
    plexus::subscriber<> sub{rig.link.b, "psk/refused", [&got](std::span<const std::byte> bytes) { got.assign(bytes.begin(), bytes.end()); }};
    plexus::publisher<> pub{rig.link.a, "psk/refused"};
    const auto delivered = [&]
    {
        pub.publish(k_marker);
        return !got.empty();
    };
    REQUIRE(poll_until(rig.ex, delivered));
    REQUIRE_FALSE(dropped.saw_local_malformed());

    publish_refused(pub);
    REQUIRE(poll_until(rig.ex, [&] { return rig.link.log_a.saw(security_kind::local_crypto_failure); }));
    REQUIRE(dropped.saw_local_malformed());
}
