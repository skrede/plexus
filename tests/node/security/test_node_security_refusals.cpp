#include "test_seal_channel.h"
#include "node_security_common.h"

#include "plexus/node.h"
#include "plexus/node_options.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/decorating_transport.h"
#include "plexus/io/intra_node_transport.h"
#include "plexus/io/wire_capturing_transport.h"

#include "plexus/io/security/attach_policy.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/detail/compat.h"

#include "plexus/testing/closed_once.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/matchers/catch_matchers.hpp>

#include <span>
#include <array>
#include <memory>
#include <utility>
#include <string_view>

namespace {

using namespace node_security_fixture;

using plexus::io::endpoint;
using plexus::io::dial_token;
using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_channel;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;
using plexus::detail::move_only_function;

// A transport that never connects: each refusal fires before the node could use it.
class inert_transport
{
public:
    using channel_type = inproc_channel<>;

    plexus::io::listen_result listen(const endpoint &ep)
    {
        return plexus::io::bound_endpoint{ep, 0, false};
    }

    void dial(const endpoint &, dial_token = {})
    {
    }

    void cancel_dial(const endpoint &, dial_token = {})
    {
    }

    void close()
    {
        m_closed.fire();
    }

    void set_accept_config(const plexus::io::accept_config &)
    {
    }

    void on_closed(move_only_function<void()> cb)
    {
        m_closed.install(std::move(cb));
    }

    void on_accepted(move_only_function<void(std::unique_ptr<channel_type>)>)
    {
    }

    void on_dialed(move_only_function<void(std::unique_ptr<channel_type>, const endpoint &, dial_token)>)
    {
    }

    void on_dial_failed(move_only_function<void(const endpoint &, plexus::io::io_error, dial_token)>)
    {
    }

    void on_error(move_only_function<void(plexus::io::io_error)>)
    {
    }

private:
    plexus::testing::closed_once m_closed;
};

class inert_member : public inert_transport
{
public:
    static constexpr std::array<std::string_view, 1> k_schemes{"tcp"};
    static constexpr std::span<const std::string_view> mux_schemes{k_schemes};
    static constexpr plexus::io::transport_kind mux_tier = plexus::io::transport_kind::remote;
};

class empty_schemes_transport : public inert_transport
{
public:
    static constexpr std::array<std::string_view, 0> mux_schemes{};
};

template<typename P, typename T>
concept composes_node = requires { typename plexus::node<P, T>; };

template<typename T>
using sealed_over    = plexus::io::decorating_transport<T, inproc_policy, test_seal_channel>;
using captured       = plexus::io::wire_capturing_transport<inproc_transport<>, inproc_policy>;
using sealed_capture = plexus::io::decorating_transport<captured, plexus::io::wire_capturing_policy<inproc_policy>, test_seal_channel>;

static_assert(!composes_node<seal_policy, sealed_over<inert_transport>>);
static_assert(!composes_node<seal_policy, sealed_over<empty_schemes_transport>>);
static_assert(composes_node<seal_policy, sealed_over<inert_member>>);
static_assert(composes_node<seal_policy, seal_transport>);
static_assert(composes_node<plexus::io::decorating_policy<plexus::io::wire_capturing_policy<inproc_policy>, test_seal_channel>, sealed_capture>);
static_assert(composes_node<inproc_policy, inert_transport>);

using plain_node = plexus::node<inproc_policy, inproc_transport<>>;
using mux_node   = plexus::node<inproc_policy, plexus::io::intra_node_transport<inproc_policy>, inert_member>;

struct host
{
    inproc_bus<> bus;
    inproc_executor<> ex;
    inproc_transport<> transport;
    plexus::discovery::static_discovery disc;

    host()
            : bus()
            , ex(bus)
            , transport(ex, bus)
            , disc({})
    {
    }
};

fake_credentials make_creds()
{
    return fake_credentials{{make_key(0x0a)}, make_key(0x0a)};
}

}

TEST_CASE("security refusal: a node with an attach policy and no credentials is refused at construction", "[node][security]")
{
    host h;
    const plexus::io::security::accept_any admit;
    plexus::node_options opts = make_opts();
    opts.attach_policy        = &admit;

    REQUIRE_THROWS_WITH(std::make_unique<plain_node>(h.ex, h.disc, make_id(0x31), h.transport, opts), "node_options: an attach policy needs security credentials");
}

TEST_CASE("security refusal: credentials on a channel that can neither seal nor secure itself are refused at construction", "[node][security]")
{
    host h;
    const fake_credentials creds = make_creds();

    REQUIRE_THROWS_WITH(std::make_unique<plain_node>(h.ex, h.disc, make_id(0x32), h.transport, secured_opts(creds, false, nullptr)),
                        "node_options: security credentials need a channel that can seal or secure itself");
}

TEST_CASE("security refusal: credentials on a multi-transport node are refused at construction", "[node][security]")
{
    host h;
    plexus::io::intra_node_transport<inproc_policy> self{h.ex};
    inert_member remote;
    const fake_credentials creds = make_creds();

    REQUIRE_THROWS_WITH(std::make_unique<mux_node>(h.ex, h.disc, make_id(0x33), self, remote, secured_opts(creds, false, nullptr)),
                        "node_options: security credentials cannot secure a node with more than one transport");
}

TEST_CASE("security refusal: credentials with handshake retries are refused at construction", "[node][security]")
{
    host h;
    seal_transport sealed{h.transport};
    const fake_credentials creds = make_creds();
    plexus::node_options opts    = secured_opts(creds, false, nullptr);
    opts.handshake_retry         = 1;

    REQUIRE_THROWS_WITH(std::make_unique<seal_node>(h.ex, h.disc, make_id(0x34), sealed, opts), "node_options: security credentials cannot be combined with handshake retries");
}

TEST_CASE("security refusal: a sealing channel without credentials is refused at construction", "[node][security]")
{
    host h;
    seal_transport sealed{h.transport};

    REQUIRE_THROWS_WITH(std::make_unique<seal_node>(h.ex, h.disc, make_id(0x35), sealed, make_opts()), "node_options: a sealing channel needs security credentials");
}
