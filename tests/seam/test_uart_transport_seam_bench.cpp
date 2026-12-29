// The driver stand-in must precede the example transport, which names the driver surface.
#include "host_uart_driver.h"

#include "esp-idf-lwip-bench/main/bench_uart.h"

#include "plexus/freertos/uart_channel.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/io/endpoint.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <vector>
#include <cstdint>
#include <utility>

using plexus::freertos::uart_channel;
using plexus::freertos::freertos_executor;

TEST_CASE("uart transport: the bench transport's poll after a destroyed dialed channel touches no freed channel", "[seam]")
{
    plexus::test::reset_uart_driver_fixture();
    freertos_executor ex;
    example::bench_uart_transport transport{ex};
    std::vector<std::unique_ptr<uart_channel>> delivered;
    transport.on_accepted([&delivered](std::unique_ptr<uart_channel> ch) { delivered.push_back(std::move(ch)); });
    transport.on_dialed([&delivered](std::unique_ptr<uart_channel> ch, const plexus::io::endpoint &, plexus::io::dial_token) { delivered.push_back(std::move(ch)); });
    transport.dial({"serial", "uart1"});
    REQUIRE(delivered.size() == 1);

    bool closed = false;
    delivered.front()->on_closed([&closed] { closed = true; });
    delivered.front()->close();
    ex.drain();
    REQUIRE(closed);
    delivered.front().reset();
    transport.poll();
    const std::uint32_t dropped = transport.dropped();

    CHECK(delivered.size() == 1);
    CHECK(dropped == 0);
}

TEST_CASE("uart transport: the bench transport and its channel are destroyed unclosed in either order", "[seam]")
{
    plexus::test::reset_uart_driver_fixture();
    freertos_executor ex;
    std::unique_ptr<uart_channel> kept;
    auto transport = std::make_unique<example::bench_uart_transport>(ex);
    transport->on_dialed([&kept](std::unique_ptr<uart_channel> ch, const plexus::io::endpoint &, plexus::io::dial_token) { kept = std::move(ch); });

    transport->dial({"serial", "uart1"});
    REQUIRE(kept);
    kept.reset();
    transport->poll();
    CHECK(transport->dropped() == 0);

    transport->dial({"serial", "uart1"});
    REQUIRE(kept);
    transport.reset();
    kept->close();
    ex.drain();
}
