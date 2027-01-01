#include "test_routing_engine_asio_common.h"

#include "plexus/io/io_error.h"
#include "plexus/io/observer.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/node_id.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <vector>

using namespace routing_asio_fixture;
using pio::io_error;
using pio::lifecycle_edge;
using pio::lifecycle_event;
using pio::disconnect_cause;

namespace {

struct disconnect_log final : pio::observer
{
    void on_peer_lifecycle(const lifecycle_event &ev) override
    {
        if(ev.edge == lifecycle_edge::disconnected)
            seen.push_back(ev);
    }

    std::vector<lifecycle_event> seen;
};

// A socket closed with bytes unread resets the connection instead of ending the stream.
bool ends_a_stream(const lifecycle_event &ev)
{
    return ev.error == io_error::broken_pipe || ev.error == io_error::connection_reset;
}

}

TEST_CASE("drop cause: over TCP a closed socket ends both kinds of session with the error it reported", "[integration][drop_cause][asio]")
{
    for(const bool dialer_closes : {false, true})
    {
        ::asio::io_context io;
        asio_node a{io, 0xA1, false};
        asio_node b{io, 0xB2, false};
        disconnect_log log;
        asio_node &closes = dialer_closes ? a : b;
        asio_node &hears  = dialer_closes ? b : a;
        hears.eng.observation().fanout().add(log);
        a.eng.note_peer(make_id(0xB2), b.listen_ep());
        a.eng.links().reach_peer(make_id(0xB2));
        plexus::testing::pump_until(
                io, [&] { return a.eng.sessions().directory().is_connected(make_id(0xB2)) && b.eng.sessions().directory().is_connected(make_id(0xA1)); }, k_pump_bound);

        const plexus::node_id closer = make_id(dialer_closes ? 0xA1 : 0xB2);
        require_session(closes.eng, make_id(dialer_closes ? 0xB2 : 0xA1)).tear_down();
        plexus::testing::pump_until(io, [&] { return !log.seen.empty(); }, k_pump_bound);
        REQUIRE(log.seen.size() == 1);
        CHECK(log.seen.front().id == closer);
        CHECK(log.seen.front().cause == disconnect_cause::transport_error);
        CHECK(ends_a_stream(log.seen.front()));
        hears.eng.observation().fanout().remove(log);
    }
}
