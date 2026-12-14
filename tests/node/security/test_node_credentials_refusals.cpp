#include "node_security_common.h"

#include "plexus/io/observer.h"
#include "plexus/io/security_event.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/matchers/catch_matchers.hpp>

#include <chrono>
#include <memory>
#include <cstdint>

namespace {

using namespace node_security_fixture;
using namespace std::chrono_literals;

enum class emptied : std::uint8_t
{
    seam,
    entropy,
    prover
};

// A custom bundle that hands out one empty factory result: an empty seam would agree a plaintext posture, empty
// entropy would send zero nonces, and an empty prover would answer with no proof.
class emptied_credentials final : public attach_credentials
{
public:
    explicit emptied_credentials(emptied which)
            : m_which(which)
            , m_inner({make_key(0x0a)}, make_key(0x0a))
    {
    }

    const attach_policy &verifier() const noexcept override
    {
        return m_inner.verifier();
    }

    attach_prover make_prover() const override
    {
        return m_which == emptied::prover ? attach_prover{} : m_inner.make_prover();
    }

    rand_fn make_entropy() const override
    {
        return m_which == emptied::entropy ? rand_fn{} : m_inner.make_entropy();
    }

    security_seam make_transcript() const override
    {
        return m_which == emptied::seam ? security_seam{} : m_inner.make_transcript();
    }

    bool derive(const security_negotiation &negotiation, session_keys &out) const override
    {
        return m_inner.derive(negotiation, out);
    }

private:
    emptied m_which;
    fake_credentials m_inner;
};

struct crypto_failures final : plexus::io::observer
{
    std::int32_t count;

    crypto_failures()
            : count(0)
    {
    }

    void on_security(const plexus::io::security_event &event) override
    {
        if(event.kind == plexus::io::security_kind::local_crypto_failure)
            ++count;
    }
};

// Node a dials eagerly and node b listens, both over one bundle that empties the same factory.
struct emptied_pair
{
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex;
    plexus::inproc::inproc_transport<> ta;
    plexus::inproc::inproc_transport<> tb;
    seal_transport sa;
    seal_transport sb;
    plexus::discovery::static_discovery disc;
    emptied_credentials creds;
    crypto_failures failures;
    seal_node a;
    seal_node b;

    explicit emptied_pair(emptied which)
            : bus()
            , ex(bus)
            , ta(ex, bus)
            , tb(ex, bus)
            , sa(ta)
            , sb(tb)
            , disc({})
            , creds(which)
            , failures()
            , a(ex, disc, make_id(0x0a), sa, secured_opts(creds, true, nullptr))
            , b(ex, disc, make_id(0x0b), sb, secured_opts(creds, false, nullptr))
    {
        plexus::testing::inspect(a).engine().observation().fanout().add(failures);
        plexus::testing::inspect(b).engine().observation().fanout().add(failures);
        a.listen({"inproc", "host-a:5000"});
        b.listen({"inproc", "host-b:6000"});
    }

    void run_for(std::chrono::milliseconds budget)
    {
        const auto until = std::chrono::steady_clock::now() + budget;
        while(std::chrono::steady_clock::now() < until)
            ex.step();
    }
};

struct sealed_host
{
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex;
    plexus::inproc::inproc_transport<> transport;
    seal_transport sealed;
    plexus::discovery::static_discovery disc;

    sealed_host()
            : bus()
            , ex(bus)
            , transport(ex, bus)
            , sealed(transport)
            , disc({})
    {
    }
};

}

TEST_CASE("security refusal: credentials whose transcript seam is empty are refused at construction", "[node][security]")
{
    sealed_host h;
    const emptied_credentials creds{emptied::seam};

    REQUIRE_THROWS_WITH(std::make_unique<seal_node>(h.ex, h.disc, make_id(0x36), h.sealed, secured_opts(creds, false, nullptr)),
                        "security credentials: a bundle with no transcript seam would leave every session unsealed");
}

TEST_CASE("security refusal: nodes whose bundle hands out empty entropy or an empty prover refuse every session as a local crypto failure", "[node][security]")
{
    for(const emptied which : {emptied::entropy, emptied::prover})
    {
        emptied_pair p{which};
        p.run_for(500ms);
        CHECK_FALSE(plexus::testing::inspect(p.a).engine().sessions().directory().is_connected(make_id(0x0b)));
        CHECK_FALSE(plexus::testing::inspect(p.b).engine().sessions().directory().is_connected(make_id(0x0a)));
        CHECK(p.failures.count > 0);
        for(const auto &channel : seal_channel::live())
            CHECK(channel.get().engages() == 0);
    }
}
