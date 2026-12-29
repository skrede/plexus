#include "test_serial_relisten_common.h"

#include "plexus/asio/serial_transport.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <unistd.h>

#include <chrono>
#include <vector>
#include <cstdint>
#include <utility>
#include <filesystem>

using namespace serial_relisten_fixture;

TEST_CASE("serial relisten: a listener whose device is gone after a teardown reports it and re-opens when the device returns", "[integration][serial]")
{
    pty_pair gone;
    pty_pair back;
    const std::filesystem::path dir  = plexus::testing::make_temp_dir("plexus-relisten-");
    const std::filesystem::path link = dir / "tty";
    std::filesystem::create_symlink(::ttyname(gone.slave), link);
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::vector<channel_ptr> accepted;
    std::int32_t errors = 0;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.on_error([&errors](pio::io_error) { ++errors; });
    transport.listen(serial_endpoint(link.string()));
    plexus::testing::pump_until(io, [&] { return accepted.size() == 1; });
    REQUIRE(accepted.size() == 1);

    std::filesystem::remove(link);
    accepted.front()->close();
    REQUIRE(plexus::testing::pump_until(io, [&] { return errors > 0; }, k_redelivery_bound));
    CHECK(accepted.size() == 1);
    std::filesystem::create_symlink(::ttyname(back.slave), link);
    REQUIRE(plexus::testing::pump_until(io, [&] { return accepted.size() == 2; }, k_return_bound));

    CHECK(carries_frame(io, *accepted.back(), back.take_master()));
    std::filesystem::remove_all(dir);
}

TEST_CASE("serial relisten: a retired channel, a dialed channel and a channel closed after the transport closes are not re-delivered", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    std::vector<channel_ptr> accepted;
    std::vector<channel_ptr> dialed;
    {
        pasio::serial_transport transport{io};
        transport.listen(serial_endpoint(::ttyname(pty.slave)));
        settle(io, k_quiet);
        transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
        CHECK(accepted.empty());
    }
    pasio::serial_transport transport{io};
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.on_dialed([&dialed](channel_ptr ch, const pio::endpoint &, pio::dial_token) { dialed.push_back(std::move(ch)); });
    transport.dial(serial_endpoint(::ttyname(pty.slave)));
    plexus::testing::pump_until(io, [&] { return dialed.size() == 1; });
    REQUIRE(dialed.size() == 1);
    dialed.front()->close();
    settle(io, k_quiet);
    CHECK(accepted.empty());
    CHECK(dialed.size() == 1);

    transport.listen(serial_endpoint(::ttyname(pty.slave)));
    plexus::testing::pump_until(io, [&] { return accepted.size() == 1; });
    REQUIRE(accepted.size() == 1);
    transport.close();
    accepted.front()->close();
    settle(io, k_quiet);

    CHECK(accepted.size() == 1);
}

TEST_CASE("serial relisten: a listen without an accept sink backs off and delivers once a sink is installed", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    REQUIRE(transport.listen(serial_endpoint(::ttyname(pty.slave))).has_value());

    // At the backoff's 5 ms floor a second holds about 200 waits; doubled each time it holds 8.
    CHECK(io.run_for(std::chrono::seconds(1)) < 20);

    std::vector<channel_ptr> accepted;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    REQUIRE(plexus::testing::pump_until(io, [&] { return accepted.size() == 1; }, k_return_bound));
    CHECK(carries_frame(io, *accepted.front(), pty.take_master()));
}
