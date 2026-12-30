#include "plexus/io/detail/transport_sinks.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/transport_backend.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <vector>
#include <cstdint>
#include <utility>

using plexus::io::endpoint;
using plexus::io::io_error;

namespace {

struct fake_channel
{
};

struct sinks : plexus::io::detail::transport_sinks<fake_channel>
{
    using transport_sinks::accepted_sink;
    using transport_sinks::dialed_sink;
    using transport_sinks::notify_closed;
    using transport_sinks::report_dial_failed;
    using transport_sinks::report_error;
    using transport_sinks::transport_sinks;
};

struct rig
{
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex;
    std::int32_t posts;
    std::int32_t closes;
    sinks owner;

    rig()
            : bus()
            , ex(bus)
            , posts(0)
            , closes(0)
            , owner(counting_post())
    {
    }

    plexus::io::post_fn counting_post()
    {
        return [this](plexus::detail::move_only_function<void()> fn)
        {
            ++posts;
            ex.post(std::move(fn));
        };
    }

    void install_on_closed()
    {
        owner.on_closed([this] { ++closes; });
    }
};

}

TEST_CASE("transport_sinks posts an installed on_closed once however often the transport settles", "[io][transport_sinks]")
{
    rig r;
    r.install_on_closed();

    r.owner.notify_closed();
    r.owner.notify_closed();
    REQUIRE(r.posts == 1);
    REQUIRE(r.closes == 0);
    r.ex.drain();
    r.owner.notify_closed();
    r.ex.drain();
    REQUIRE(r.posts == 1);
    REQUIRE(r.closes == 1);
}

TEST_CASE("transport_sinks posts every on_closed installed after the transport settled, once each", "[io][transport_sinks]")
{
    rig r;
    r.owner.notify_closed();
    REQUIRE(r.posts == 0);

    r.install_on_closed();
    REQUIRE(r.posts == 1);
    r.ex.drain();
    r.install_on_closed();
    r.owner.notify_closed();
    r.ex.drain();
    REQUIRE(r.posts == 2);
    REQUIRE(r.closes == 2);
}

TEST_CASE("transport_sinks settles with no on_closed installed and posts nothing", "[io][transport_sinks]")
{
    rig r;

    r.owner.notify_closed();
    r.owner.notify_closed();
    REQUIRE(r.posts == 0);
    REQUIRE_FALSE(r.ex.step());
}

TEST_CASE("transport_sinks drops a dial failure and an error with no sink installed", "[io][transport_sinks]")
{
    rig r;

    r.owner.report_dial_failed(endpoint{"tcp", "127.0.0.1:1"}, io_error::connection_refused, plexus::io::dial_token{1, 1});
    r.owner.report_error(io_error::broken_pipe);
    REQUIRE_FALSE(r.owner.accepted_sink());
    REQUIRE_FALSE(r.owner.dialed_sink());
    REQUIRE(r.posts == 0);
}

TEST_CASE("transport_sinks hands each report to the sink installed for it", "[io][transport_sinks]")
{
    rig r;
    const endpoint peer{"tcp", "127.0.0.1:1"};
    std::vector<std::pair<endpoint, io_error>> failed;
    std::vector<io_error> errors;
    std::int32_t accepted = 0;
    r.owner.on_dial_failed([&failed](const endpoint &ep, io_error e, plexus::io::dial_token) { failed.emplace_back(ep, e); });
    r.owner.on_error([&errors](io_error e) { errors.push_back(e); });
    r.owner.on_accepted([&accepted](std::unique_ptr<fake_channel> ch) { accepted += ch ? 1 : 0; });

    r.owner.report_dial_failed(peer, io_error::unsupported, plexus::io::dial_token{1, 1});
    r.owner.report_error(io_error::connection_reset);
    r.owner.accepted_sink()(std::make_unique<fake_channel>());
    REQUIRE(failed.size() == 1);
    CHECK(failed.front().first == peer);
    CHECK(failed.front().second == io_error::unsupported);
    REQUIRE(errors == std::vector{io_error::connection_reset});
    REQUIRE(accepted == 1);
    REQUIRE(r.posts == 0);
}
