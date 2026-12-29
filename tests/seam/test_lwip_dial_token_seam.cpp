#include "scripted_dial_socket.h"

#include "plexus/freertos/lwip_rx_task.h"
#include "plexus/freertos/lwip_transport.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <vector>
#include <cstddef>
#include <utility>
#include <system_error>

using plexus::io::io_error;
using plexus::io::dial_token;
using plexus::test::dial_script;
using plexus::test::g_dial_script;
using plexus::test::scripted_acceptor;
using plexus::test::scripted_dial_socket;

namespace {

constexpr dial_token k_first{1, 4};
constexpr dial_token k_second{2, 9};

const plexus::io::endpoint k_peer{"tcp", "10.0.0.1:7000"};

struct failed_dial
{
    io_error error;
    dial_token token;

    bool operator==(const failed_dial &) const = default;
};

using tokens   = std::vector<dial_token>;
using failures = std::vector<failed_dial>;

template<std::size_t MaxClients>
struct token_rig
{
    using transport_type = plexus::freertos::lwip_transport<scripted_dial_socket, scripted_acceptor, MaxClients>;
    using channel_ptr    = std::unique_ptr<typename transport_type::channel_type>;

    plexus::freertos::freertos_executor ex;
    transport_type transport;
    tokens connected;
    failures failed;
    std::vector<channel_ptr> channels;

    token_rig()
            : ex()
            , transport(ex)
            , connected()
            , failed()
            , channels()
    {
        g_dial_script = dial_script{};
        transport.on_accepted([this](channel_ptr ch) { channels.push_back(std::move(ch)); });
        transport.on_dial_failed([this](const plexus::io::endpoint &, io_error e, dial_token token) { failed.push_back({e, token}); });
        transport.on_dialed(
                [this](channel_ptr ch, const plexus::io::endpoint &, dial_token token)
                {
                    channels.push_back(std::move(ch));
                    connected.push_back(token);
                });
    }

    void pump()
    {
        transport.poll();
        ex.drain();
    }
};

}

TEST_CASE("lwip dial token: a canceled dial leaves a sibling to the same endpoint to connect", "[seam][lwip_dial][dial_token]")
{
    token_rig<2> rig;
    rig.transport.dial(k_peer, k_first);
    rig.transport.dial(k_peer, k_second);
    rig.pump();
    rig.transport.cancel_dial(k_peer, k_first);
    CHECK(rig.failed.empty());
    CHECK(g_dial_script.closes == 1);

    g_dial_script.outcome = std::error_code{};
    rig.pump();
    rig.pump();
    CHECK(rig.failed == failures{{io_error::operation_aborted, k_first}});
    CHECK(rig.connected == tokens{k_second});
}

TEST_CASE("lwip dial token: a cancel without a token ends only the dial issued without one", "[seam][lwip_dial][dial_token]")
{
    token_rig<2> rig;
    rig.transport.dial(k_peer);
    rig.transport.dial(k_peer, k_second);
    rig.transport.cancel_dial(k_peer);
    g_dial_script.outcome = std::error_code{};
    rig.pump();

    CHECK(rig.failed == failures{{io_error::operation_aborted, dial_token{}}});
    CHECK(rig.connected == tokens{k_second});
}

TEST_CASE("lwip dial token: a connect that cannot start and one that fails later report their dial's token", "[seam][lwip_dial][dial_token]")
{
    token_rig<1> rig;
    g_dial_script.start = std::make_error_code(std::errc::connection_refused);
    rig.transport.dial(k_peer, k_first);
    CHECK(rig.failed.empty());
    rig.pump();
    CHECK(rig.failed == failures{{io_error::connection_refused, k_first}});

    g_dial_script.start   = std::error_code{};
    g_dial_script.outcome = std::make_error_code(std::errc::connection_aborted);
    rig.transport.dial(k_peer, k_second);
    rig.pump();
    CHECK(rig.failed == failures{{io_error::connection_refused, k_first}, {io_error::timed_out, k_second}});
    CHECK(rig.connected.empty());
}

TEST_CASE("lwip dial token: a dial past the pending table or into a full view set is refused with its token", "[seam][lwip_dial][dial_token]")
{
    token_rig<1> rig;
    rig.transport.dial(k_peer, k_first);
    rig.transport.dial(k_peer, k_second);
    rig.pump();
    CHECK(rig.failed == failures{{io_error::would_block, k_second}});

    g_dial_script.outcome = std::error_code{};
    rig.pump();
    REQUIRE(rig.connected == tokens{k_first});
    rig.failed.clear();
    rig.transport.dial(k_peer, k_second);
    CHECK(rig.failed.empty());
    rig.pump();
    CHECK(rig.failed == failures{{io_error::would_block, k_second}});
    CHECK(rig.connected == tokens{k_first});
}

TEST_CASE("lwip dial token: a dial that completes once an accept has filled the view set fails with its token", "[seam][lwip_dial][dial_token]")
{
    token_rig<1> rig;
    REQUIRE(rig.transport.listen({"tcp", "0.0.0.0:7000"}));
    rig.transport.dial(k_peer, k_first);
    g_dial_script.accept_ready = true;
    g_dial_script.outcome      = std::error_code{};
    rig.pump();

    CHECK(rig.channels.size() == 1);
    CHECK(rig.failed == failures{{io_error::would_block, k_first}});
    CHECK(rig.connected.empty());
}

TEST_CASE("lwip dial token: a dial whose channel cannot be set up fails with its token", "[seam][lwip_dial][dial_token]")
{
    token_rig<1> rig;
    rig.transport.use_rx_task(plexus::freertos::task_options{4096});
    g_dial_script.receive_timeout_accepted = false;
    g_dial_script.outcome                  = std::error_code{};
    rig.transport.dial(k_peer, k_first);
    rig.pump();

    CHECK(rig.failed == failures{{io_error::unknown, k_first}});
    CHECK(rig.connected.empty());
}

TEST_CASE("lwip dial token: a transport that closes aborts each pending dial with that dial's token", "[seam][lwip_dial][dial_token]")
{
    token_rig<2> rig;
    rig.transport.dial(k_peer, k_first);
    rig.transport.dial(k_peer, k_second);
    rig.transport.close();
    CHECK(rig.failed.empty());
    rig.pump();

    CHECK(rig.failed == failures{{io_error::operation_aborted, k_first}, {io_error::operation_aborted, k_second}});
    CHECK(rig.connected.empty());
}
