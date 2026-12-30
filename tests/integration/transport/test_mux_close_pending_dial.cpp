#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/multiplexing_transport.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <utility>

namespace {

namespace pio = plexus::io;

using clock_type    = std::chrono::steady_clock;
using bus_type      = plexus::inproc::inproc_bus<clock_type>;
using executor_type = plexus::inproc::inproc_executor<clock_type>;

struct inproc_member : plexus::inproc::inproc_transport<clock_type>
{
    using plexus::inproc::inproc_transport<clock_type>::inproc_transport;
    using channel_type = plexus::inproc::inproc_channel<clock_type>;

    static constexpr pio::transport_kind mux_tier = pio::transport_kind::local;
};

using inproc_mux = pio::multiplexing_transport<inproc_member>;

const pio::endpoint k_nobody{"inproc", "nobody"};

struct mux_over_inproc
{
    bus_type bus{};
    executor_type ex{bus};
    inproc_member member{ex, bus};
    std::unique_ptr<inproc_mux> mux{std::make_unique<inproc_mux>([this](auto fn) { ex.post(std::move(fn)); }, member)};
    std::vector<std::string> events{};

    mux_over_inproc()
    {
        mux->on_dial_failed([this](const pio::endpoint &ep, pio::io_error e, pio::dial_token)
                            { events.push_back(ep.address + (e == pio::io_error::operation_aborted ? " aborted" : " failed")); });
        mux->on_closed([this] { events.push_back("closed"); });
    }

    void run()
    {
        while(ex.step())
        {
        }
    }
};

}

TEST_CASE("mux close pending dial: a dial pending on a member is reported once as aborted, before on_closed", "[integration][mux][close]")
{
    mux_over_inproc t;
    t.mux->dial(k_nobody);
    t.mux->close();
    CHECK(t.events.empty());

    t.run();
    CHECK(t.events == std::vector<std::string>{"nobody aborted", "closed"});
}

TEST_CASE("mux close pending dial: a multiplexer destroyed before its member reports hears of no dial", "[integration][mux][close]")
{
    mux_over_inproc t;
    t.mux->dial(k_nobody);
    t.mux->close();
    t.mux.reset();

    t.run();
    CHECK(t.events.empty());
}

TEST_CASE("mux close pending dial: a later owner of a closed member keeps its sink when the multiplexer is destroyed", "[integration][mux][close]")
{
    mux_over_inproc t;
    t.mux->close();
    t.run();
    REQUIRE(t.events == std::vector<std::string>{"closed"});

    t.member.on_dial_failed([&t](const pio::endpoint &ep, pio::io_error, pio::dial_token) { t.events.push_back(ep.address + " later"); });
    t.mux.reset();
    t.member.dial(k_nobody);
    t.run();
    CHECK(t.events == std::vector<std::string>{"closed", "nobody later"});
}
