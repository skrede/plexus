#include "destruction_cells.h"
#include "destruction_paths.h"
#include "destruction_matrix_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/endpoint_id.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace destruction;

namespace {

void idle(teardown path)
{
    pair_cell c;
    c.s.subscribe("matrix/topic");
    c.p.publisher("matrix/topic").publish(k_sample);
    c.env.ex.drain();
    REQUIRE(c.s.live().connected == 0);
    tear_down(path, c.env, c.s, c.p);
    finish(path, c.env, c.s, c.p);
}

// The peer has accepted and answered; its handshake reply is in flight toward the subject.
void mid_handshake(teardown path)
{
    pair_cell c;
    c.s.node().dial(c.p.endpoint());
    step_until(c.env, [&c] { return engine_of(c.p).sessions().directory().has_session(oracle::node_id_of(0x0A)); });
    REQUIRE_FALSE(engine_of(c.s).sessions().directory().is_connected(slot_of(c.p)));
    tear_down(path, c.env, c.s, c.p);
    finish(path, c.env, c.s, c.p);
}

// The echo reply is in flight toward the subject and the silent call waits on its deadline.
void pending_request(teardown path)
{
    pair_cell c;
    establish(c);
    c.p.serve("matrix/echo", true);
    c.p.serve("matrix/silent", false);
    c.env.ex.drain();
    c.s.call("matrix/silent", std::chrono::milliseconds(2000));
    c.s.call("matrix/echo", std::chrono::milliseconds(2000));
    step_until(c.env, [&c] { return c.p.live().served == 2; });
    REQUIRE(c.s.live().replies == 0);
    tear_down(path, c.env, c.s, c.p);
    finish(path, c.env, c.s, c.p);
}

// The relay is the subject and the consumer its peer; two of three samples are still on their way through it.
void relaying(teardown path)
{
    relay_cell c;
    c.r.node().dial(c.o.endpoint());
    c.r.node().dial(c.k.endpoint());
    c.env.ex.drain();
    plexus::publisher<> &pub = c.o.publisher("matrix/relayed");
    c.env.ex.drain();
    c.k.subscribe("matrix/relayed");
    c.env.ex.drain();
    for(std::int32_t i = 0; i < 3; ++i)
        pub.publish(k_sample);
    step_until(c.env, [&c] { return c.k.live().delivered == 1; });
    tear_down(path, c.env, c.r, c.k);
    finish(path, c.env, c.r, c.k, c.o);
}

// The whole path runs inside the bystander's callback for the first sample, while the subject's copies are queued.
void in_subscriber_callback(teardown path)
{
    triple_cell c;
    c.w.node().dial(c.p.endpoint());
    establish(c);
    plexus::publisher<> &pub = c.p.publisher("matrix/topic");
    bool torn                = false;
    std::int32_t seen_before = -1;
    c.w.subscribe("matrix/topic",
                  [&c, &torn, &seen_before, path]
                  {
                      if(std::exchange(torn, true))
                          return;
                      seen_before = c.s.live().delivered;
                      tear_down_inside(path, c.s, c.p);
                  });
    c.s.subscribe("matrix/topic");
    c.env.ex.drain();
    pub.publish(k_sample);
    pub.publish(k_sample);
    step_until(c.env, [&torn] { return torn; });
    finish(path, c.env, c.s, c.p, c.w);
    REQUIRE(seen_before < 2);
    REQUIRE(c.s.live().destroyed);
}

// A dial to an endpoint nobody listens on fails and arms the redial backoff; the established session stays up.
void timer_armed(teardown path)
{
    pair_cell c;
    establish(c);
    const plexus::io::endpoint nowhere{"inproc", "host-void:9000"};
    c.s.node().dial(nowhere);
    c.env.ex.drain();
    REQUIRE(engine_of(c.s).sessions().directory().attempt_count(plexus::io::endpoint_id(nowhere)) == 1);
    REQUIRE_FALSE(engine_of(c.s).sessions().directory().is_dead(plexus::io::endpoint_id(nowhere)));
    tear_down(path, c.env, c.s, c.p);
    finish(path, c.env, c.s, c.p);
}

void run(scenario state, teardown path)
{
    switch(state)
    {
        case scenario::idle:
            return idle(path);
        case scenario::mid_handshake:
            return mid_handshake(path);
        case scenario::pending_request:
            return pending_request(path);
        case scenario::relaying:
            return relaying(path);
        case scenario::in_subscriber_callback:
            return in_subscriber_callback(path);
        case scenario::timer_armed:
            return timer_armed(path);
    }
}

}

TEST_CASE("destruction matrix: a destroyed node runs no callback after its destruction", "[oracle][destruction]")
{
    const scenario state = GENERATE(scenario::idle, scenario::mid_handshake, scenario::pending_request, scenario::relaying, scenario::in_subscriber_callback, scenario::timer_armed);
    const teardown path  = GENERATE(teardown::close_then_destroy, teardown::destroy_without_close, teardown::destroy_peer_first);
    INFO("state: " << k_scenario_names[static_cast<std::size_t>(state)] << ", path: " << k_teardown_names[static_cast<std::size_t>(path)]);
    test_clock::reset();
    run(state, path);
}
