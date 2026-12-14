#include "node_security_common.h"

#include "plexus/io/observer.h"
#include "plexus/io/security_event.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <vector>
#include <iterator>
#include <algorithm>

namespace {

using namespace node_security_fixture;
using namespace std::chrono_literals;

using plexus::io::security_kind;
using plexus::io::security_event;
using plexus::io::security_cause;

struct security_events final : plexus::io::observer
{
    std::vector<security_event> events;

    security_events()
            : events()
    {
    }

    void on_security(const security_event &event) override
    {
        events.push_back(event);
    }
};

// The dialer is eager and the responder lazy, so the pair holds one session; only the dialer is observed.
struct events_pair
{
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex;
    plexus::inproc::inproc_transport<> ta;
    plexus::inproc::inproc_transport<> tb;
    seal_transport sa;
    seal_transport sb;
    plexus::discovery::static_discovery disc;
    fake_credentials creds_a;
    fake_credentials creds_b;
    security_events seen;
    seal_node a;
    seal_node b;

    events_pair()
            : bus()
            , ex(bus)
            , ta(ex, bus)
            , tb(ex, bus)
            , sa(ta)
            , sb(tb)
            , disc({})
            , creds_a({make_key(0x0a), make_key(0x0b)}, make_key(0x0a))
            , creds_b({make_key(0x0a), make_key(0x0b)}, make_key(0x0b))
            , seen()
            , a(ex, disc, make_id(0x0a), sa, secured_opts(creds_a, true, nullptr))
            , b(ex, disc, make_id(0x0b), sb, secured_opts(creds_b, false, nullptr))
    {
        plexus::testing::inspect(a).engine().observation().fanout().add(seen);
        a.listen({"inproc", "host-a:5000"});
        b.listen({"inproc", "host-b:6000"});
    }

    template<typename Done>
    bool run_until(Done done, std::chrono::milliseconds budget = 3000ms)
    {
        const auto until = std::chrono::steady_clock::now() + budget;
        while(!done() && std::chrono::steady_clock::now() < until)
            ex.step();
        return done();
    }

    std::vector<security_event> rekeys() const
    {
        std::vector<security_event> found;
        std::ranges::copy_if(seen.events, std::back_inserter(found), [](const security_event &ev) { return ev.kind == security_kind::rekey; });
        return found;
    }
};

seal_channel &channel_keyed_by(const fake_credentials &creds)
{
    const auto &live = seal_channel::live();
    const auto it    = std::ranges::find_if(live, [&](const seal_channel &c) { return c.keys() && c.keys()->send == creds.tally().last_keys.send; });
    REQUIRE(it != live.end());
    return *it;
}

}

TEST_CASE("security events: a rekey a session's channel reports reaches the node's observer naming the peer", "[node][security]")
{
    events_pair p;
    REQUIRE(p.run_until([&] { return plexus::testing::inspect(p.a).engine().sessions().directory().is_connected(make_id(0x0b)); }));

    channel_keyed_by(p.creds_a).raise_security(security_event{.kind = security_kind::rekey, .peer = plexus::node_id{}, .cause = security_cause::none});
    p.run_until([&] { return !p.rekeys().empty(); });
    p.ex.drain();

    const auto rekeys = p.rekeys();
    REQUIRE(rekeys.size() == 1);
    REQUIRE(rekeys.front().peer == make_id(0x0b));
    REQUIRE(rekeys.front().cause == security_cause::none);
}
