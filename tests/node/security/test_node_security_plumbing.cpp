#include "node_security_common.h"

#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/node_options.h"

#include "plexus/io/security/attach_facts.h"
#include "plexus/io/security/attach_policy.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/wire/handshake.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/matchers/catch_matchers.hpp>

#include <span>
#include <chrono>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <algorithm>

namespace {

using namespace node_security_fixture;
using namespace std::chrono_literals;

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;

class refuse_all final : public attach_policy
{
public:
    bool decide(const plexus::io::security::attach_facts &) const noexcept override
    {
        return false;
    }
};

// The dialer is eager and the responder lazy, so the pair holds one session, as two eager nodes would hold two.
struct security_pair
{
    inproc_bus<> bus;
    inproc_executor<> ex;
    inproc_transport<> ta;
    inproc_transport<> tb;
    seal_transport sa;
    seal_transport sb;
    plexus::discovery::static_discovery disc;
    fake_credentials creds_a;
    fake_credentials creds_b;
    seal_node a;
    seal_node b;

    explicit security_pair(const attach_policy *responder_policy = nullptr)
            : bus()
            , ex(bus)
            , ta(ex, bus)
            , tb(ex, bus)
            , sa(ta)
            , sb(tb)
            , disc({})
            , creds_a({make_key(0x0a), make_key(0x0b)}, make_key(0x0a))
            , creds_b({make_key(0x0a), make_key(0x0b)}, make_key(0x0b))
            , a(ex, disc, make_id(0x0a), sa, secured_opts(creds_a, true, nullptr))
            , b(ex, disc, make_id(0x0b), sb, secured_opts(creds_b, false, responder_policy))
    {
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

    bool connected()
    {
        return run_until([this] { return plexus::testing::inspect(a).engine().sessions().directory().is_connected(make_id(0x0b)); });
    }
};

std::span<const std::byte> as_bytes(const std::string &s)
{
    return {reinterpret_cast<const std::byte *>(s.data()), s.size()};
}

seal_channel &channel_keyed_by(const fake_credentials &creds)
{
    const auto &live = seal_channel::live();
    const auto it    = std::ranges::find_if(live, [&](const seal_channel &c) { return c.keys() && c.keys()->send == creds.tally().last_keys.send; });
    REQUIRE(it != live.end());
    return *it;
}

}

TEST_CASE("security plumbing: two nodes holding credentials attach, exchange a message and engage each session's channel once on each side", "[node][security]")
{
    security_pair p;
    REQUIRE(p.connected());

    std::vector<std::string> got;
    plexus::subscriber<> s{p.a, "topic", [&](std::span<const std::byte> b) { got.emplace_back(reinterpret_cast<const char *>(b.data()), b.size()); }};
    plexus::publisher<> pub{p.b, "topic"};
    p.ex.drain();
    pub.publish(as_bytes("sealed-path"));
    REQUIRE(p.run_until([&] { return got.size() == 1; }));
    REQUIRE(got.front() == "sealed-path");

    for(const fake_credentials *creds : {&p.creds_a, &p.creds_b})
    {
        REQUIRE(creds->tally().provers == 1);
        REQUIRE(creds->tally().entropies == 1);
        REQUIRE(creds->tally().derives == 1);
        REQUIRE(channel_keyed_by(*creds).engages() == 1);
    }
    REQUIRE(seal_channel::live().size() == 2);
    REQUIRE(p.creds_a.tally().last_keys.cipher == plexus::wire::cipher_offer_bits::chacha20_poly1305);
    REQUIRE(p.creds_a.tally().last_keys.send == p.creds_b.tally().last_keys.recv);
    REQUIRE(p.creds_a.tally().last_keys.recv == p.creds_b.tally().last_keys.send);
}

TEST_CASE("security plumbing: a reconnect mints a fresh prover and entropy and engages the new session's channel", "[node][security]")
{
    security_pair p;
    REQUIRE(p.connected());
    const session_keys first = p.creds_a.tally().last_keys;

    channel_keyed_by(p.creds_b).close();
    REQUIRE(p.run_until([&] { return p.creds_a.tally().derives == 2 && p.creds_b.tally().derives == 2; }));
    REQUIRE(p.connected());

    for(const fake_credentials *creds : {&p.creds_a, &p.creds_b})
    {
        REQUIRE(creds->tally().provers == 2);
        REQUIRE(creds->tally().entropies == 2);
        REQUIRE(channel_keyed_by(*creds).engages() == 1);
    }
    REQUIRE(p.creds_a.tally().last_keys.send != first.send);
}

TEST_CASE("security plumbing: credentials set on an engine that already holds a session are refused", "[node][security]")
{
    security_pair p;
    REQUIRE(p.connected());

    REQUIRE_THROWS_WITH(plexus::testing::inspect(p.a).engine().sessions().set_security(p.creds_a), "routing_engine: security credentials must be set before the first peer slot");
}

TEST_CASE("security plumbing: a custom attach policy refusing the peer stops an attach the credentials admit", "[node][security]")
{
    const refuse_all refuse;
    security_pair refused{&refuse};
    REQUIRE_FALSE(refused.run_until([&] { return plexus::testing::inspect(refused.a).engine().sessions().directory().is_connected(make_id(0x0b)); }, 500ms));
    REQUIRE(refused.creds_b.tally().derives == 0);

    const plexus::io::security::accept_any admit;
    security_pair admitted{&admit};
    REQUIRE(admitted.connected());
}
