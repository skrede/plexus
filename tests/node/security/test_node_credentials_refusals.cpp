#include "node_security_common.h"

#include "plexus/io/security_seam.h"

#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/matchers/catch_matchers.hpp>

#include <memory>

namespace {

using namespace node_security_fixture;

// A custom bundle that hands out no transcript seam, so a session would agree a plaintext posture and never engage.
class seamless_credentials final : public attach_credentials
{
public:
    seamless_credentials()
            : m_inner({make_key(0x0a)}, make_key(0x0a))
    {
    }

    const attach_policy &verifier() const noexcept override
    {
        return m_inner.verifier();
    }

    attach_prover make_prover() const override
    {
        return m_inner.make_prover();
    }

    rand_fn make_entropy() const override
    {
        return m_inner.make_entropy();
    }

    security_seam make_transcript() const override
    {
        return {};
    }

    bool derive(const security_negotiation &negotiation, session_keys &out) const override
    {
        return m_inner.derive(negotiation, out);
    }

private:
    fake_credentials m_inner;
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
    const seamless_credentials creds;

    REQUIRE_THROWS_WITH(std::make_unique<seal_node>(h.ex, h.disc, make_id(0x36), h.sealed, secured_opts(creds, false, nullptr)),
                        "security credentials: a bundle with no transcript seam would leave every session unsealed");
}
