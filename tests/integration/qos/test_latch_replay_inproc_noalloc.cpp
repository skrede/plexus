#include "test_latch_replay_inproc_common.h"

#include "support/alloc_counter.h"

#include "plexus/testing/inline_verbs.h"

#include <catch2/catch_test_macros.hpp>

using namespace latch_replay_fixture;

// A non-allocating sink Policy for the LATCH-NOALLOC gate (mirrors the message
// forwarder oracle's sink Policy): the byte_channel records send sizes without
// copying, so a forwarder<sink_policy> latched publish exercises framing +
// retention with no transport-side allocation — isolating the retention path so a
// clean 0 is the proof.
namespace {

struct sink_executor
{
};

class sink_channel
{
public:
    explicit sink_channel(sink_executor &)
            : m_total_bytes(0)
            , m_sends(0)
    {
    }

    sink_channel(sink_executor &, std::error_code &)
            : m_total_bytes(0)
            , m_sends(0)
    {
    }

    void send(std::span<const std::byte> d)
    {
        m_total_bytes += d.size();
        ++m_sends;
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

    std::size_t sends() const noexcept
    {
        return m_sends;
    }

private:
    std::size_t m_total_bytes;
    std::size_t m_sends;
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

}

TEST_CASE("inproc LATCH-NOALLOC: steady-state latched publishing adds no retention allocation "
          "beyond the frame-once publish",
          "[integration][latch][inproc]")
{
    using sink_forwarder = plexus::io::message_forwarder<sink_policy>;

    const std::string payload = "steady-state-latched-body";
    constexpr int K           = 256;

    // The per-publish allocation count over a single subscriber, with the topic either
    // latched (per-topic slot retains in the loop) or not (publish + fan-out only). The
    // replay path is NOT in the measured loop (it fires only on subscribe), so this gate
    // isolates the per-publish RETENTION cost: the slot retains the already-framed shared
    // owner by addref, so it adds nothing beyond the frame-once publish owner.
    const auto allocs_per_publish = [&](bool latched)
    {
        sink_executor ex;
        sink_channel ch(ex);
        plexus::log::null_logger log_sink;
        sink_forwarder fwd{log_sink};
        sink_forwarder::peer peer{ch, "node-a"};
        if(latched)
            fwd.latch("topic");
        fwd.admission().attach_for_fanout(peer, "topic");
        fwd.publisher().publish("topic", as_bytes(payload)); // warm-up: grow scratch AND first-touch the slot
        plexus::testing::reset_alloc_count();
        const auto before = plexus::testing::alloc_count();
        for(int i = 0; i < K; ++i)
            fwd.publisher().publish("topic", as_bytes(payload));
        const auto after = plexus::testing::alloc_count();
        REQUIRE(ch.sends() >= static_cast<std::size_t>(K)); // every latched publish fanned out
        return after - before;
    };

    // Retention adds nothing beyond the publish: the latched and unlatched per-publish
    // allocation counts are identical — the slot retains the frame owner by addref.
    REQUIRE(allocs_per_publish(true) == allocs_per_publish(false));
}
