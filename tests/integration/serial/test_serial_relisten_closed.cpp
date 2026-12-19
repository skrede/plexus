#include "test_serial_common.h"

#include "plexus/asio/serial_channel.h"
#include "plexus/asio/serial_transport.h"

#include "plexus/io/endpoint.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <unistd.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <utility>

using namespace serial_fixture;

namespace {

using channel_ptr = std::unique_ptr<pasio::serial_channel>;

constexpr std::chrono::seconds k_redelivery_bound{2};
constexpr std::chrono::milliseconds k_quiet{300};

pio::endpoint serial_endpoint(const std::string &device)
{
    return {"serial", device + "@115200"};
}

}

TEST_CASE("serial relisten: a channel from a listen the transport closed does not re-open its port after a new listen", "[integration][serial]")
{
    pty_pair closed_port;
    pty_pair open_port;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::vector<channel_ptr> accepted;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.listen(serial_endpoint(::ttyname(closed_port.slave)));
    plexus::testing::pump_until(io, [&] { return accepted.size() == 1; });
    REQUIRE(accepted.size() == 1);
    transport.close();
    transport.listen(serial_endpoint(::ttyname(open_port.slave)));
    plexus::testing::pump_until(io, [&] { return accepted.size() == 2; });
    REQUIRE(accepted.size() == 2);

    accepted.front()->close();
    settle(io, k_quiet);
    CHECK(accepted.size() == 2);

    accepted.back()->close();
    CHECK(plexus::testing::pump_until(io, [&] { return accepted.size() == 3; }, k_redelivery_bound));
}
