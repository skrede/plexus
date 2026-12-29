#include "test_serial_relisten_common.h"

#include "plexus/asio/serial_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <unistd.h>

#include <array>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace serial_relisten_fixture;

namespace {

void collect_accepts(pasio::serial_transport &transport, std::vector<channel_ptr> &accepted)
{
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
}

bool listen_and_accept(::asio::io_context &io, pasio::serial_transport &transport, const pty_pair &pty, const std::vector<channel_ptr> &accepted)
{
    const std::size_t before = accepted.size();
    return transport.listen(serial_endpoint(::ttyname(pty.slave))) && plexus::testing::pump_until(io, [&] { return accepted.size() == before + 1; });
}

}

TEST_CASE("serial reclaim: close empties the listen arms and a channel closed after it re-opens nothing", "[integration][serial]")
{
    std::array<pty_pair, 3> ptys;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::vector<channel_ptr> accepted;
    collect_accepts(transport, accepted);
    for(const pty_pair &pty : ptys)
        REQUIRE(listen_and_accept(io, transport, pty, accepted));
    CHECK(transport.listen_arm_count() == 3);

    transport.close();
    CHECK(transport.listen_arm_count() == 0);
    for(const channel_ptr &ch : accepted)
        ch->close();
    settle(io, k_quiet);
    CHECK(accepted.size() == 3);
}

TEST_CASE("serial reclaim: a transport destroyed with a delivered channel open leaves the channel closable", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    std::vector<channel_ptr> accepted;
    {
        pasio::serial_transport transport{io};
        collect_accepts(transport, accepted);
        REQUIRE(listen_and_accept(io, transport, pty, accepted));
    }
    accepted.front()->close();
    settle(io, k_quiet);
    CHECK(accepted.size() == 1);
}

TEST_CASE("serial reclaim: a close with no listen arm posts on_closed once and a second close posts nothing", "[integration][serial]")
{
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::int32_t closed = 0;
    transport.on_closed([&closed] { ++closed; });
    transport.close();
    CHECK(closed == 0);
    settle(io);
    CHECK(closed == 1);

    transport.close();
    settle(io);
    CHECK(closed == 1);
}

// The io_context never runs after the channel is destroyed unclosed, because its aborted read still names it.
TEST_CASE("serial reclaim: a channel destroyed unclosed unlinks its arm, so close and destruction never reach it", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    std::vector<channel_ptr> accepted;
    {
        pasio::serial_transport transport{io};
        collect_accepts(transport, accepted);
        REQUIRE(listen_and_accept(io, transport, pty, accepted));
        accepted.clear();
        transport.close();
        CHECK(transport.listen_arm_count() == 0);
    }
    CHECK(accepted.empty());
}

TEST_CASE("serial reclaim: a channel closed before its transport closes is destroyed after it without reaching its arm", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::vector<channel_ptr> accepted;
    collect_accepts(transport, accepted);
    REQUIRE(listen_and_accept(io, transport, pty, accepted));
    accepted.front()->close();
    transport.close();
    settle(io, k_quiet);
    CHECK(accepted.size() == 1);

    accepted.clear();
    settle(io, k_quiet);
    CHECK(accepted.empty());
}

TEST_CASE("serial reclaim: a canceled dial reports one aborted failure and never opens its port", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::vector<plexus::io::io_error> failures;
    std::vector<channel_ptr> dialed;
    transport.on_dial_failed([&failures](const plexus::io::endpoint &, plexus::io::io_error e, plexus::io::dial_token) { failures.push_back(e); });
    transport.on_dialed([&dialed](channel_ptr ch, const plexus::io::endpoint &, plexus::io::dial_token) { dialed.push_back(std::move(ch)); });

    const plexus::io::endpoint ep = serial_endpoint(::ttyname(pty.slave));
    transport.dial(ep);
    transport.cancel_dial(ep);
    CHECK(failures.empty());
    settle(io, k_quiet);

    CHECK(failures == std::vector{plexus::io::io_error::operation_aborted});
    CHECK(dialed.empty());
}
