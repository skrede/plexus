#include "posted_queue.h"
#include "noop_notifier.h"

#include "plexus/shm/shm_mux_member.h"

#include "plexus/native/shm_region_broker.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/reliability.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <string>
#include <vector>
#include <utility>

using plexus::io::io_error;
using plexus::io::dial_token;

namespace {

using shm_member = plexus::shm::shm_mux_member<plexus::native::shm_region_broker, plexus::testing::noop_notifier>;

constexpr dial_token k_first{1, 4};
constexpr dial_token k_second{2, 9};

}

TEST_CASE("shm member dial token a dial that opens its ring and one that cannot each report their own token", "[shm][dial_token]")
{
    plexus::testing::posted_queue queue;
    plexus::native::shm_region_broker broker;
    shm_member shm{broker, queue.post(), plexus::io::reliability::reliable, plexus::io::congestion::block};
    const std::string prefix = "dial_token." + std::to_string(plexus::testing::process_id());
    std::vector<dial_token> connected;
    std::vector<std::pair<io_error, dial_token>> failed;
    std::unique_ptr<shm_member::channel_type> dialed;
    shm.on_dial_failed([&failed](const plexus::io::endpoint &, io_error e, dial_token token) { failed.emplace_back(e, token); });
    shm.on_dialed(
            [&](std::unique_ptr<shm_member::channel_type> ch, const plexus::io::endpoint &, dial_token token)
            {
                dialed = std::move(ch);
                connected.push_back(token);
            });

    shm.dial({"shm", prefix + ".opened"}, k_first);
    shm.cancel_dial({"shm", prefix + ".opened"}, k_first);
    shm.set_max_ring_slab_bytes(1);
    shm.dial({"shm", prefix + ".refused"}, k_second);
    queue.drain();

    CHECK(connected == std::vector<dial_token>{k_first});
    CHECK(failed == std::vector<std::pair<io_error, dial_token>>{{io_error::connection_refused, k_second}});
}
