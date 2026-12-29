// The driver stand-in must precede the example transport, which names the driver surface.
#include "host_uart_driver.h"

#include "esp-idf/main/uart_transport.h"

#include "support/serial_bytes.h"

#include "plexus/freertos/uart_channel.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <array>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>

using plexus::freertos::uart_channel;
using plexus::freertos::freertos_executor;

namespace {

using channel_ptr = std::unique_ptr<uart_channel>;

constexpr std::array<std::byte, 4> k_payload{std::byte{0xC0}, std::byte{0xFF}, std::byte{0xEE}, std::byte{0x01}};

std::vector<std::byte> framed_on_wire()
{
    return plexus::testing::serial_bytes(
            plexus::wire::encode_frame(plexus::wire::frame_header{.type = plexus::wire::msg_type::unidirectional, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = 0},
                                       std::span<const std::byte>{k_payload}));
}

// The engine closes a torn-down channel and destroys it only after its posted on_closed has run.
void close_and_drain(freertos_executor &ex, uart_channel &ch)
{
    bool closed = false;
    ch.on_closed([&closed] { closed = true; });
    ch.close();
    ex.drain();
    REQUIRE(closed);
}

void reclaim(freertos_executor &ex, channel_ptr &ch)
{
    close_and_drain(ex, *ch);
    ch.reset();
}

}

TEST_CASE("uart transport: a poll after the engine destroys a torn-down channel touches no freed channel", "[seam]")
{
    plexus::test::reset_uart_driver_fixture();
    freertos_executor ex;
    example::uart_transport transport{ex};
    std::vector<channel_ptr> accepted;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.listen({"serial", ""});
    REQUIRE(accepted.size() == 1);

    reclaim(ex, accepted.front());
    transport.poll();

    CHECK(accepted.size() == 2);
}

TEST_CASE("uart transport: a listen delivers a fresh channel once the delivered channel closes", "[seam]")
{
    plexus::test::reset_uart_driver_fixture();
    freertos_executor ex;
    example::uart_transport transport{ex};
    std::vector<channel_ptr> accepted;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.listen({"serial", ""});
    REQUIRE(accepted.size() == 1);

    close_and_drain(ex, *accepted.front());
    transport.poll();
    REQUIRE(accepted.size() == 2);
    REQUIRE(accepted.back() != accepted.front());

    std::vector<std::byte> received;
    accepted.back()->on_data([&received](std::span<const std::byte> frame) { received.assign(frame.begin(), frame.end()); });
    plexus::test::uart_fixture().rx = framed_on_wire();
    transport.poll();

    REQUIRE(received.size() == plexus::wire::header_size + k_payload.size());
    CHECK(std::equal(k_payload.begin(), k_payload.end(), received.begin() + plexus::wire::header_size));
    CHECK(plexus::test::uart_driver_fixture().installs == 1);
}

TEST_CASE("uart transport: a dialed channel's teardown and a closed transport deliver nothing more", "[seam]")
{
    plexus::test::reset_uart_driver_fixture();
    freertos_executor ex;
    std::int32_t dialed = 0;
    std::vector<channel_ptr> kept;
    {
        example::uart_transport transport{ex};
        transport.on_accepted([&kept](channel_ptr ch) { kept.push_back(std::move(ch)); });
        transport.on_dialed(
                [&kept, &dialed](channel_ptr ch, const plexus::io::endpoint &, plexus::io::dial_token)
                {
                    ++dialed;
                    kept.push_back(std::move(ch));
                });
        transport.dial({"serial", ""});
        REQUIRE(kept.size() == 1);
        close_and_drain(ex, *kept.back());
        transport.poll();
        CHECK(kept.size() == 1);
        CHECK(dialed == 1);
    }
    example::uart_transport transport{ex};
    transport.on_accepted([&kept](channel_ptr ch) { kept.push_back(std::move(ch)); });
    transport.listen({"serial", ""});
    REQUIRE(kept.size() == 2);
    transport.close();
    close_and_drain(ex, *kept.back());
    transport.poll();

    CHECK(kept.size() == 2);
}

TEST_CASE("uart transport: a channel closed after its transport is destroyed never reaches it", "[seam]")
{
    plexus::test::reset_uart_driver_fixture();
    freertos_executor ex;
    std::vector<channel_ptr> kept;
    auto transport = std::make_unique<example::uart_transport>(ex);
    transport->on_accepted([&kept](channel_ptr ch) { kept.push_back(std::move(ch)); });
    transport->on_dialed([&kept](channel_ptr ch, const plexus::io::endpoint &, plexus::io::dial_token) { kept.push_back(std::move(ch)); });
    transport->listen({"serial", ""});
    transport->dial({"serial", ""});
    REQUIRE(kept.size() == 2);

    transport.reset();
    close_and_drain(ex, *kept.front());
    close_and_drain(ex, *kept.back());
}

TEST_CASE("uart transport: a channel destroyed unclosed is polled no more and a listen delivers its successor", "[seam]")
{
    plexus::test::reset_uart_driver_fixture();
    freertos_executor ex;
    example::uart_transport transport{ex};
    std::vector<channel_ptr> accepted;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.listen({"serial", ""});
    REQUIRE(accepted.size() == 1);

    accepted.front().reset();
    transport.poll();

    CHECK(accepted.size() == 2);
}

TEST_CASE("uart transport: a listen returns its endpoint and closing posts one on_closed", "[seam]")
{
    plexus::test::reset_uart_driver_fixture();
    freertos_executor ex;
    example::uart_transport transport{ex};
    std::int32_t closed = 0;
    transport.on_closed([&closed] { ++closed; });
    const plexus::io::listen_result bound = transport.listen({"serial", "uart0"});
    REQUIRE(bound.has_value());
    CHECK(bound->local == plexus::io::endpoint{"serial", "uart0"});

    transport.close();
    transport.close();
    CHECK(closed == 0);
    ex.drain();

    CHECK(closed == 1);
}
