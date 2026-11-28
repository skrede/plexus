#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/unix_policy.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/unix_transport.h"

#include "plexus/testing/platform.h"

#include <asio/io_context.hpp>

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <filesystem>

using namespace node_psk_fixture;

namespace {

using tcp_layer  = sealed_layer<plexus::asio::asio_transport, plexus::asio::asio_policy>;
using unix_layer = sealed_layer<plexus::asio::unix_transport, plexus::asio::unix_policy>;

// The listener unlinks its socket file on stop, but the directory is removed only once it is empty.
struct socket_dir
{
    std::filesystem::path dir;
    std::string path;

    socket_dir()
            : dir(plexus::testing::make_temp_dir("pxk-"))
            , path((dir / "s").string())
    {
    }

    ~socket_dir()
    {
        plexus::testing::remove_socket_path(path);
        std::filesystem::remove(dir);
    }
};

template<typename Transport, typename Layer>
struct stream_rig
{
    ::asio::io_context io;
    Transport ta;
    Transport tb;
    Layer la;
    Layer lb;
    psk_credentials creds;
    psk_link<typename Layer::node_type> link;

    stream_rig()
            : io()
            , ta(io)
            , tb(io)
            , la(ta)
            , lb(tb)
            , creds(make_credentials(0x51))
            , link(io, la.outer, lb.outer, psk_opts(&creds), psk_opts(&creds))
    {
    }

    bool exchanges_marker()
    {
        return poll_until(io, [this] { return link.connected(); }) && delivers_marker(link.a, link.b, io) && echoes_marker(link.a, link.b, io);
    }
};

}

TEST_CASE("psk node tcp: two PSK nodes exchange pub/sub and RPC sealed over TCP, the marker absent from every tapped send", "[node][security][psk]")
{
    stream_rig<plexus::asio::asio_transport, tcp_layer> rig;
    rig.link.a.listen({"tcp", "127.0.0.1:0"});
    rig.link.b.dial({"tcp", "127.0.0.1:" + std::to_string(rig.ta.port())});

    REQUIRE(rig.exchanges_marker());
    REQUIRE(rig.link.quiet());
    REQUIRE_FALSE(tapped().empty());
    REQUIRE_FALSE(tapped_contains(k_marker));
}

TEST_CASE("psk node unix: two PSK nodes exchange pub/sub and RPC sealed over a unix socket, the marker absent from every tapped send", "[node][security][psk]")
{
    const socket_dir sock;
    stream_rig<plexus::asio::unix_transport, unix_layer> rig;
    rig.link.a.listen({"unix", sock.path});
    rig.link.b.dial({"unix", sock.path});

    REQUIRE(rig.exchanges_marker());
    REQUIRE(rig.link.quiet());
    REQUIRE_FALSE(tapped().empty());
    REQUIRE_FALSE(tapped_contains(k_marker));
}
