#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/unix_transport.h"

#include "plexus/asio/shm/shm_member.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/io/security_seam.h"

#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"
#include "plexus/io/security/attach_credentials.h"

#include "plexus/native/posix_shm_region_broker.h"

#include "plexus/discovery/static_discovery.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/matchers/catch_matchers.hpp>

#include <asio/io_context.hpp>

#include <span>
#include <memory>
#include <cstddef>

namespace {

namespace pasio = plexus::asio;
namespace psec  = plexus::io::security;

using shm_node = plexus::node<pasio::asio_policy, pasio::shm::shm_member, pasio::unix_transport, pasio::asio_transport>;

// The node refuses before it consults any of these, so none needs to prove, verify or derive anything.
class unused_credentials final : public psec::attach_credentials
{
public:
    unused_credentials()
            : m_verifier()
    {
    }

    const psec::attach_policy &verifier() const noexcept override
    {
        return m_verifier;
    }

    psec::attach_prover make_prover() const override
    {
        return {};
    }

    psec::rand_fn make_entropy() const override
    {
        return [](std::span<std::byte>) { return false; };
    }

    plexus::io::security_seam make_transcript() const override
    {
        return {};
    }

    bool derive(const plexus::io::security_negotiation &, psec::session_keys &) const override
    {
        return false;
    }

private:
    psec::accept_any m_verifier;
};

struct shm_host
{
    ::asio::io_context io;
    plexus::native::posix_shm_region_broker broker;
    plexus::discovery::static_discovery disc;
    pasio::shm::shm_member shm;
    pasio::unix_transport local;
    pasio::asio_transport remote;

    shm_host()
            : io()
            , broker()
            , disc({})
            , shm(pasio::shm::make_shm_member(io, broker))
            , local(io)
            , remote(io)
    {
    }
};

}

TEST_CASE("security refusal: credentials on a node with a shared-memory member are refused at construction", "[node][security]")
{
    shm_host h;
    const unused_credentials creds;
    plexus::node_options opts;
    opts.security = &creds;
    plexus::node_id id{};
    id[0] = std::byte{0x36};

    REQUIRE_THROWS_WITH(std::make_unique<shm_node>(h.io, h.disc, id, h.shm, h.local, h.remote, opts),
                        "node_options: security credentials cannot secure a node with a shared-memory member");
}
