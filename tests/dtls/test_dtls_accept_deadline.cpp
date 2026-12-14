#include "dtls_pumps.h"
#include "dtls_silent_peer.h"
#include "dtls_identity_fixture.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/tls/dtls_policy.h"
#include "plexus/tls/dtls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace pdt  = plexus::dtls_test;
namespace ptls = plexus::tls;

namespace {

using namespace std::chrono_literals;

using dtls_node = plexus::node<ptls::dtls_policy, ptls::dtls_transport>;

constexpr std::chrono::milliseconds k_window{300};

struct edge_log final : plexus::io::observer
{
    std::int32_t connected;

    edge_log()
            : connected(0)
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++connected;
    }
};

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

plexus::node_options windowed()
{
    plexus::node_options opts;
    opts.handshake_timeout = k_window;
    return opts;
}

}

TEST_CASE("dtls.accept_deadline: a source silent after the cookie exchange is retired after one handshake window", "[dtls][accept]")
{
    pdt::identity_fixture srv("ad_srv");
    pdt::identity_fixture cli("ad_cli");
    ::asio::io_context io;
    const ptls::tls_credential server_cred = pdt::pin_one(srv, cli.digest);
    const ptls::tls_credential client_cred = pdt::pin_one(cli, srv.digest);
    ptls::dtls_transport ta{io, server_cred};
    ptls::dtls_transport tb{io, client_cred};
    plexus::discovery::static_discovery disc_a{{}};
    plexus::discovery::static_discovery disc_b{{}};
    edge_log edges_a;
    edge_log edges_b;
    dtls_node a{io, disc_a, make_id(0x0A), ta, windowed()};
    plexus::testing::inspect(a).engine().observation().fanout().add(edges_a);
    a.listen({"dtls", "127.0.0.1:0"});
    pdt::cookie_client client(io, cli, srv, ta.port());

    client.exchange_cookie();
    pdt::settle(io, k_window + 1000ms);
    client.take();
    client.probe();
    CHECK(client.await_handshake(pdt::k_hello_verify_request, 1s));

    dtls_node b{io, disc_b, make_id(0x0B), tb, plexus::node_options{}};
    plexus::testing::inspect(b).engine().observation().fanout().add(edges_b);
    b.dial({"dtls", "127.0.0.1:" + std::to_string(ta.port())});
    REQUIRE(plexus::testing::pump_until(io, [&] { return edges_a.connected == 1 && edges_b.connected == 1; }, 5s));
}
