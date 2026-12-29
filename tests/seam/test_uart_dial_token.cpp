// The driver stand-in must precede the example transports, which name the driver surface.
#include "host_uart_driver.h"

#include "esp-idf/main/uart_transport.h"

#include "esp-idf-lwip-bench/main/bench_uart.h"

#include "plexus/freertos/uart_channel.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/dial_token.h"

#include <catch2/catch_template_test_macros.hpp>

#include <memory>
#include <vector>
#include <utility>

using plexus::io::dial_token;
using plexus::freertos::uart_channel;

TEMPLATE_TEST_CASE("uart dial token: a dial delivers its channel with its token and a cancel after it changes nothing", "[seam][dial_token]", example::uart_transport,
                   example::bench_uart_transport)
{
    plexus::test::reset_uart_driver_fixture();
    constexpr dial_token token{1, 4};
    const plexus::io::endpoint ep{"serial", "uart1"};
    plexus::freertos::freertos_executor ex;
    TestType transport{ex};
    std::vector<dial_token> connected;
    std::unique_ptr<uart_channel> dialed;
    transport.on_dialed(
            [&](std::unique_ptr<uart_channel> ch, const plexus::io::endpoint &, dial_token answered)
            {
                dialed = std::move(ch);
                connected.push_back(answered);
            });

    transport.dial(ep, token);
    transport.cancel_dial(ep, token);
    ex.drain();

    CHECK(connected == std::vector<dial_token>{token});
    CHECK(dialed != nullptr);
}
