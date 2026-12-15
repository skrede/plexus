#include "test_reqres_roundtrip_inproc_common.h"

#include "support/alloc_counter.h"

#include "plexus/testing/inline_verbs.h"

#include <catch2/catch_test_macros.hpp>

using namespace reqres_inproc_fixture;

namespace {

struct sink_executor
{
};

class sink_channel
{
public:
    explicit sink_channel(sink_executor &)
            : m_pending(0)
    {
    }

    sink_channel(sink_executor &, std::error_code &)
            : m_pending(0)
    {
    }

    // send records the last frame for a DEFERRED route (the test pumps it after call() returns,
    // so the response never re-enters the caller before its pending entry exists — mirroring the
    // production post discipline, not a reentrant synchronous send).
    void send(std::span<const std::byte> d)
    {
        m_last.assign(d.begin(), d.end());
        ++m_pending;
    }

    void close()
    {
    }

    plexus::io::endpoint remote_endpoint() const
    {
        return {};
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)>)
    {
    }

    void on_closed(plexus::detail::move_only_function<void()>)
    {
    }

    void on_error(plexus::detail::move_only_function<void(plexus::io::io_error)>)
    {
    }

    void on_protocol_close(plexus::detail::move_only_function<void(plexus::wire::close_cause)>)
    {
    }

    const std::vector<std::byte> &last() const noexcept
    {
        return m_last;
    }

    int pending() const noexcept
    {
        return m_pending;
    }

private:
    std::vector<std::byte> m_last;
    int m_pending;
};

struct sink_timer
{
    explicit sink_timer(sink_executor &)
    {
    }

    sink_timer(sink_executor &, std::error_code &)
    {
    }

    void expires_after(std::chrono::milliseconds)
    {
    }

    void async_wait(plexus::detail::move_only_function<void(std::error_code)>)
    {
    }

    void cancel()
    {
    }
};

struct sink_policy : plexus::testing::inline_verbs<sink_executor &>
{
    using byte_channel_type = sink_channel;
    using timer_type        = sink_timer;
    using byte_owner        = std::shared_ptr<const void>;
};

static_assert(plexus::Policy<sink_policy>);

using sink_forwarder = plexus::io::procedure_forwarder<sink_policy>;

struct sink_rpc_pair
{
    sink_executor ex;
    sink_channel caller_ch;
    sink_channel provider_ch;
    plexus::log::null_logger log_sink;
    sink_forwarder caller;
    sink_forwarder provider;
    plexus::io::frame_router caller_router;
    plexus::io::frame_router provider_router;
    sink_forwarder::peer caller_peer;
    sink_forwarder::peer provider_peer;
    const std::string ret_body;
    const std::string param;
    std::int32_t replies;

    sink_rpc_pair()
            : ex()
            , caller_ch(ex)
            , provider_ch(ex)
            , log_sink()
            , caller{ex, k_long_deadline, log_sink}
            , provider{ex, k_long_deadline, log_sink}
            , caller_router{log_sink}
            , provider_router{log_sink}
            , caller_peer{caller_ch, "provider-node"}
            , provider_peer{provider_ch, "caller-node"}
            , ret_body("return-bytes")
            , param("steady-param")
            , replies(0)
    {
        provider_router.on_rpc_request([this](std::span<const std::byte> inner) { provider.deliver_request(provider_peer, inner); });
        caller_router.on_rpc_response([this](std::span<const std::byte> inner) { caller.deliver_response(caller_peer, inner); });
        provider.serve("svc", [this](std::span<const std::byte>, sink_forwarder::reply_fn &reply) { reply(rpc_status::success, as_bytes(ret_body)); });
    }

    void run_request()
    {
        caller.call(caller_peer, "svc", as_bytes(param),
                    [this](rpc_status s, std::span<const std::byte>)
                    {
                        if(s == rpc_status::success)
                            ++replies;
                    });
    }

    void pump_request()
    {
        provider_router.route(caller_ch.last());
    }

    void pump_response()
    {
        caller_router.route(provider_ch.last());
    }

    void round_trip()
    {
        run_request();
        pump_request();
        pump_response();
    }

    std::size_t correlate_round_allocs(std::int32_t n)
    {
        plexus::testing::reset_alloc_count();
        const auto before = plexus::testing::alloc_count();
        for(std::int32_t i = 0; i < n; ++i)
            round_trip();
        return plexus::testing::alloc_count() - before;
    }
};

}

// The rpc dispatch path has two measured segments over a non-allocating sink Policy, so the only heap that could
// appear is the forwarder's own:
//   (A) the provider receive tail: decode the request, dispatch over opaque bytes, frame a reply into reused scratch.
//       The registry is grown at serve(), so after warm-up this steady-state reply path allocates nothing.
//   (B) the caller correlate/match round: call() inserts a per-corr_id node into the bounded outstanding table and
//       arms a per-call deadline timer; deliver_response cancels the timer and erases the node. A node-based
//       unordered_map does not pool, so each in-flight call churns a small constant number of heap blocks (entry
//       node, bucket rehash, timer, its type-erased async_wait handler): bounded, proportional to the calls, not
//       unbounded growth.
TEST_CASE("inproc rpc dispatch path is allocation-free; the correlation table churns one node per "
          "call",
          "[integration][reqres][inproc]")
{
    sink_rpc_pair rpc;

    // Warm-up: one full cycle grows every reused scratch and proves the cycle resolves.
    rpc.round_trip();
    REQUIRE(rpc.replies == 1);

    constexpr int K = 256;

    // Segment (A): feed the SAME warm request frame K times. No outstanding-table insertion here, so the delta must be
    // a clean 0.
    {
        const auto sends_before = rpc.provider_ch.pending();
        plexus::testing::reset_alloc_count();
        const auto before = plexus::testing::alloc_count();
        for(int i = 0; i < K; ++i)
            rpc.pump_request();
        const auto after = plexus::testing::alloc_count();
        REQUIRE(rpc.provider_ch.pending() - sends_before == K); // every dispatch replied
        REQUIRE(after - before == 0);                           // decode + dispatch + reply: ZERO alloc
    }

    // Segment (B): the same full call -> correlate -> match cycle measured at two loop counts. An identical per-call
    // cost means it scales with in-flight calls, not total throughput.
    const std::int32_t replies_before = rpc.replies;
    const std::size_t allocs_k        = rpc.correlate_round_allocs(K);
    const std::size_t allocs_2k       = rpc.correlate_round_allocs(2 * K);
    REQUIRE(rpc.replies - replies_before == K + 2 * K); // every cycle resolved

    REQUIRE(allocs_2k == 2 * allocs_k);
    REQUIRE(allocs_k % static_cast<std::size_t>(K) == 0);
    const std::size_t per_call = allocs_k / static_cast<std::size_t>(K);
    REQUIRE(per_call >= 1); // correlation + timeout tracking is not free (a node + a timer per in-flight call)
    REQUIRE(per_call <= 4); // but it is a small bounded constant, not the dispatch path
}
