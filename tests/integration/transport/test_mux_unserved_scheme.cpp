#include "recording_observer.h"

#include "plexus/node.h"
#include "plexus/muxify.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/unix_transport.h"

#include "plexus/discovery/contact_card.h"
#include "plexus/discovery/static_discovery.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/mux_selection.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/multiplexing_transport.h"

#include "plexus/detail/compat.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <span>
#include <array>
#include <deque>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace {

namespace pio   = plexus::io;
namespace pasio = plexus::asio;

using stream_mux = pio::multiplexing_transport<pasio::unix_transport, pasio::asio_transport>;

const pio::endpoint k_unserved{"bogus", "127.0.0.1:7000"};

pio::post_fn post_to(::asio::io_context &io)
{
    return [&io](plexus::detail::move_only_function<void()> fn) { pasio::asio_policy::post(io, std::move(fn)); };
}

using dial_failure = std::pair<pio::endpoint, pio::io_error>;

struct counting_mux : stream_mux
{
    std::int32_t dials;

    counting_mux(::asio::io_context &io, pasio::unix_transport &local, pasio::asio_transport &remote)
            : stream_mux(post_to(io), local, remote)
            , dials(0)
    {
    }

    void dial(const pio::endpoint &ep, pio::dial_token token = {})
    {
        ++dials;
        stream_mux::dial(ep, token);
    }
};

// Records the routing and settling verbs it receives, and reports its close when finish() is called.
struct held_member
{
    using channel_type = pasio::asio_transport::channel_type;
    static constexpr std::array<std::string_view, 1> mux_schemes{"tcp"};
    static constexpr pio::transport_kind mux_tier = pio::transport_kind::remote;

    bool finishes_in_close{false};
    std::int32_t dials{0};
    std::int32_t closes{0};
    std::int32_t cancels{0};
    std::uint32_t pending_cap{0};
    plexus::detail::move_only_function<void()> closed_cb{};

    pio::listen_result listen(const pio::endpoint &ep)
    {
        return pio::bound_endpoint{ep, 0, false};
    }

    void dial(const pio::endpoint &, pio::dial_token = {})
    {
        ++dials;
    }

    void cancel_dial(const pio::endpoint &, pio::dial_token = {})
    {
        ++cancels;
    }

    void close()
    {
        ++closes;
        if(finishes_in_close)
            finish();
    }

    void set_accept_config(const pio::accept_config &cfg)
    {
        pending_cap = cfg.pending_cap;
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        closed_cb = std::move(cb);
    }

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>)>)
    {
    }

    void on_dialed(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>, const pio::endpoint &, pio::dial_token)>)
    {
    }

    void on_dial_failed(plexus::detail::move_only_function<void(const pio::endpoint &, pio::io_error, pio::dial_token)>)
    {
    }

    void on_error(plexus::detail::move_only_function<void(pio::io_error)>)
    {
    }

    void finish()
    {
        if(auto cb = std::exchange(closed_cb, nullptr))
            cb();
    }
};

struct held_udp_member : held_member
{
    static constexpr std::array<std::string_view, 1> mux_schemes{"udp"};
};

struct undialable_member : held_member
{
    static constexpr std::array<std::string_view, 2> mux_schemes{"tcp", "self"};
    static constexpr bool mux_dialable = false;
};

using pair_mux = pio::multiplexing_transport<held_member, held_member>;

// Posted work waits until run() runs it in order.
struct work_queue
{
    std::deque<plexus::detail::move_only_function<void()>> work{};

    pio::post_fn post()
    {
        return [this](plexus::detail::move_only_function<void()> fn) { work.push_back(std::move(fn)); };
    }

    void run()
    {
        while(!work.empty())
        {
            auto fn = std::move(work.front());
            work.pop_front();
            fn();
        }
    }
};

using mux_node = plexus::node<plexus::muxify<pasio::asio_policy>, counting_mux>;

plexus::node_options eager_redialer()
{
    plexus::node_options opts;
    opts.dial_eagerly = true;
    opts.reconnect    = pio::reconnect_options{.min_delay = std::chrono::milliseconds(1), .max_delay = std::chrono::milliseconds(5)};
    return opts;
}

}

TEST_CASE("mux unserved scheme: a listen is refused by its result and a dial by one posted failure", "[integration][mux][unserved]")
{
    ::asio::io_context io;
    pasio::unix_transport local{io};
    pasio::asio_transport remote{io};
    stream_mux mux{post_to(io), local, remote};
    std::vector<dial_failure> failures;
    std::int32_t errors = 0;
    mux.on_dial_failed([&](const pio::endpoint &ep, pio::io_error e, pio::dial_token) { failures.emplace_back(ep, e); });
    mux.on_error([&](pio::io_error) { ++errors; });

    const pio::listen_result bound = mux.listen(k_unserved);
    REQUIRE_FALSE(bound);
    CHECK(bound.error() == pio::io_error::unsupported);

    mux.dial(k_unserved);
    CHECK(failures.empty());
    io.run();
    CHECK(failures == std::vector<dial_failure>{{k_unserved, pio::io_error::unsupported}});
    CHECK(errors == 0);
}

TEST_CASE("mux unserved scheme: a node gives up a peer advertised only on it after one dial", "[integration][mux][unserved][node]")
{
    ::asio::io_context io;
    pasio::unix_transport local{io};
    pasio::asio_transport remote{io};
    counting_mux mux{io, local, remote};
    const plexus::node_id peer{std::byte{0x0B}};
    plexus::discovery::static_discovery disc{{{"peer", pio::endpoint{"", "127.0.0.1"}, {{"node_id", plexus::discovery::detail::hex_encode(peer)}, {"plexus/bogus/port", "7000"}}}}};
    recording_observer observer;
    mux_node node{io, disc, plexus::node_id{std::byte{0x0A}}, mux, eager_redialer()};
    node.add_observer(observer);

    REQUIRE(plexus::testing::pump_until(io, [&] { return observer.for_peer(peer).dead == 1; }));
    plexus::testing::pump_until(io, [&] { return mux.dials > 1; }, std::chrono::milliseconds(100));
    CHECK(mux.dials == 1);
    CHECK(observer.for_peer(peer).dead == 1);
}

TEST_CASE("mux unserved scheme: a scheme only an undialable member serves is refused", "[integration][mux][unserved]")
{
    work_queue queue;
    undialable_member self;
    held_member remote;
    pio::multiplexing_transport<undialable_member, held_member> mux{queue.post(), self, remote};
    std::vector<dial_failure> failures;
    mux.on_dial_failed([&](const pio::endpoint &ep, pio::io_error e, pio::dial_token) { failures.emplace_back(ep, e); });

    const pio::listen_result bound = mux.listen({"self", "node"});
    REQUIRE_FALSE(bound);
    CHECK(bound.error() == pio::io_error::unsupported);
    mux.dial({"self", "node"});
    mux.dial({"tcp", "host:1"});
    queue.run();

    CHECK(failures == std::vector<dial_failure>{{{"self", "node"}, pio::io_error::unsupported}});
    CHECK(self.dials == 0);
    CHECK(remote.dials == 1);
}

TEST_CASE("mux cancel: every dialable member of the scheme is asked and the selection hook is not", "[integration][mux][cancel]")
{
    held_member first;
    held_member second;
    held_udp_member other;
    undialable_member self;
    std::int32_t selections  = 0;
    pio::selection_hook hook = [&selections](const pio::endpoint &, std::span<const pio::mux_candidate>) { return static_cast<std::size_t>(selections++); };
    pio::multiplexing_transport<held_member, held_member, held_udp_member, undialable_member> mux{[](auto) {}, first, second, other, self, {}, std::move(hook)};

    mux.cancel_dial({"tcp", "host:1"});
    mux.cancel_dial(k_unserved);

    CHECK(first.cancels == 1);
    CHECK(second.cancels == 1);
    CHECK(other.cancels == 0);
    CHECK(self.cancels == 0);
    CHECK(selections == 0);
}

TEST_CASE("mux accept config: every member receives it, an undialable one included", "[integration][mux][accept]")
{
    held_member remote;
    undialable_member self;
    pio::multiplexing_transport<held_member, undialable_member> mux{[](auto) {}, remote, self};

    mux.set_accept_config(pio::accept_config{.pending_cap = 7});

    CHECK(remote.pending_cap == 7);
    CHECK(self.pending_cap == 7);
}

TEST_CASE("mux close: on_closed is posted once, after the last member's own", "[integration][mux][close]")
{
    work_queue queue;
    held_member first;
    held_member second;
    pair_mux mux{queue.post(), first, second};
    std::int32_t closed = 0;
    mux.on_closed([&closed] { ++closed; });

    mux.close();
    mux.close();
    CHECK(first.closes == 1);
    CHECK(second.closes == 1);
    first.finish();
    CHECK(queue.work.empty());

    second.finish();
    CHECK(closed == 0);
    queue.run();
    CHECK(closed == 1);
}

TEST_CASE("mux close: a member that closed before the multiplexer is not waited for", "[integration][mux][close]")
{
    work_queue queue;
    held_member early;
    held_member late;
    pair_mux mux{queue.post(), early, late};
    std::int32_t closed = 0;
    mux.on_closed([&closed] { ++closed; });

    SECTION("one of two")
    {
        early.finish();
        mux.close();
        CHECK(queue.work.empty());
        late.finish();
    }
    SECTION("both")
    {
        early.finish();
        late.finish();
        CHECK(queue.work.empty());
        mux.close();
    }
    CHECK(closed == 0);
    queue.run();
    CHECK(closed == 1);
}

TEST_CASE("mux close: a refused dial still queued is reported before on_closed", "[integration][mux][close]")
{
    work_queue queue;
    held_member first;
    held_member second;
    pair_mux mux{queue.post(), first, second};
    std::vector<std::string_view> events;
    mux.on_dial_failed([&events](const pio::endpoint &, pio::io_error, pio::dial_token) { events.push_back("dial failed"); });
    mux.on_closed([&events] { events.push_back("closed"); });

    mux.dial(k_unserved);
    mux.close();
    first.finish();
    second.finish();
    CHECK(queue.work.size() == 1);
    queue.run();

    CHECK(events == std::vector<std::string_view>{"dial failed", "closed"});
}

TEST_CASE("mux close: a member that reports from inside its own close settles nothing before the last is closed", "[integration][mux][close]")
{
    held_member first;
    held_member second;
    pair_mux mux{[](auto fn) { fn(); }, first, second};
    std::vector<std::int32_t> closes_seen;
    mux.on_closed([&] { closes_seen.push_back(second.closes); });

    second.finish();
    first.finishes_in_close = true;
    mux.close();
    CHECK(closes_seen == std::vector<std::int32_t>{1});
}

TEST_CASE("mux teardown: a destroyed multiplexer withdraws the closed handlers its members still hold", "[integration][mux][close]")
{
    work_queue queue;
    held_member first;
    held_member second;
    auto mux                  = std::make_unique<pair_mux>(queue.post(), first, second);
    std::int32_t closed       = 0;
    std::int32_t later_closed = 0;
    mux->on_closed([&closed] { ++closed; });
    REQUIRE(first.closed_cb);
    REQUIRE(second.closed_cb);

    SECTION("destroyed unclosed")
    {
        mux.reset();
        CHECK_FALSE(first.closed_cb);
    }
    SECTION("destroyed while one member still closes, it leaves the other's later owner alone")
    {
        mux->close();
        first.finish();
        first.on_closed([&later_closed] { ++later_closed; });
        mux.reset();
        first.finish();
        CHECK(later_closed == 1);
    }
    CHECK_FALSE(second.closed_cb);
    second.finish();
    queue.run();
    CHECK(closed == 0);
}
