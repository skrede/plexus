#include "posted_queue.h"
#include "noop_notifier.h"

#include "plexus/shm/shm_mux_member.h"

#include "plexus/native/shm_region_broker.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/reliability.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/intra_node_transport.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <string>
#include <cstdint>
#include <utility>

namespace {

using shm_member = plexus::shm::shm_mux_member<plexus::native::shm_region_broker, plexus::testing::noop_notifier>;
using intra_node = plexus::io::intra_node_transport<plexus::inproc::inproc_policy>;

static_assert(!intra_node::mux_dialable);

struct shm_host
{
    explicit shm_host(const char *tag)
            : queue()
            , broker()
            , shm(broker, queue.post(), plexus::io::reliability::reliable, plexus::io::congestion::block)
            , ep{"shm", std::string("member_shape.") + tag + "." + std::to_string(plexus::testing::process_id())}
    {
    }

    plexus::testing::posted_queue queue;
    plexus::native::shm_region_broker broker;
    shm_member shm;
    plexus::io::endpoint ep;
};

}

TEST_CASE("shm member shape a listen returns a portless bound endpoint and has already delivered its accept", "[shm][member_shape]")
{
    shm_host h{"listen"};
    std::unique_ptr<shm_member::channel_type> accepted;
    h.shm.on_accepted([&accepted](std::unique_ptr<shm_member::channel_type> ch) { accepted = std::move(ch); });

    const auto bound = h.shm.listen(h.ep);
    REQUIRE(bound.has_value());
    CHECK(accepted != nullptr);
    CHECK(bound->local == h.ep);
    CHECK(bound->port == 0);
    CHECK_FALSE(bound->wildcard);
}

TEST_CASE("shm member shape a listen whose ring cannot be opened returns the error a dial reports for it", "[shm][member_shape]")
{
    shm_host h{"refused"};
    h.shm.set_max_ring_slab_bytes(1);
    std::int32_t accepts = 0;
    plexus::io::io_error dial_error{};
    h.shm.on_accepted([&accepts](std::unique_ptr<shm_member::channel_type>) { ++accepts; });
    h.shm.on_dial_failed([&dial_error](const plexus::io::endpoint &, plexus::io::io_error e, plexus::io::dial_token) { dial_error = e; });

    const auto bound = h.shm.listen(h.ep);
    h.shm.dial(h.ep);
    REQUIRE_FALSE(bound.has_value());
    CHECK(bound.error() == plexus::io::io_error::connection_refused);
    CHECK(bound.error() == dial_error);
    CHECK(accepts == 0);
}

TEST_CASE("shm member shape a cancel after a dial reports nothing more", "[shm][member_shape]")
{
    shm_host h{"cancel"};
    std::int32_t failures = 0;
    std::unique_ptr<shm_member::channel_type> dialed;
    h.shm.on_dialed([&dialed](std::unique_ptr<shm_member::channel_type> ch, const plexus::io::endpoint &, plexus::io::dial_token) { dialed = std::move(ch); });
    h.shm.on_dial_failed([&failures](const plexus::io::endpoint &, plexus::io::io_error, plexus::io::dial_token) { ++failures; });

    h.shm.dial(h.ep);
    REQUIRE(dialed);
    h.shm.set_accept_config(plexus::io::accept_config{});
    h.shm.cancel_dial(h.ep);
    CHECK(h.queue.size() == 0);
    h.queue.drain();
    CHECK(failures == 0);
}

TEST_CASE("shm member shape a member closed twice posts one on_closed", "[shm][member_shape]")
{
    shm_host h{"closed"};
    std::int32_t closes = 0;
    h.shm.on_closed([&closes] { ++closes; });

    h.shm.close();
    h.shm.close();
    CHECK(closes == 0);
    h.queue.drain();
    CHECK(closes == 1);
}

TEST_CASE("intra-node member shape a listen is unsupported and a close posts one on_closed", "[shm][member_shape]")
{
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex{bus};
    intra_node self{ex};
    std::int32_t closes = 0;
    self.on_closed([&closes] { ++closes; });

    const plexus::io::endpoint ep{"inproc", "self"};
    const auto bound = self.listen(ep);
    REQUIRE_FALSE(bound.has_value());
    CHECK(bound.error() == plexus::io::io_error::unsupported);
    self.set_accept_config(plexus::io::accept_config{});
    self.cancel_dial(ep);

    self.close();
    self.close();
    CHECK(closes == 0);
    ex.drain();
    CHECK(closes == 1);
}
