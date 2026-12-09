// A single node whose only transport is the intra-node self-route: it publishes a typed request to its
// own "request" subscriber, which echoes it on "reply", whose subscriber stops the round-trip clock and
// issues the next request. The typed lane delivers each message by address, so the shared encode
// counter, emitted beside the per-tier latency samples, witnesses that no serialization ran.

#include "bench_workload.h"
#include "onboard_policy.h"

#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/node_options.h"
#include "plexus/loopback_node.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/io/message_info.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/freertos/device_runtime.h"
#include "plexus/freertos/freertos_executor.h"

#include "freertos/FreeRTOS.h"
// task.h requires FreeRTOS.h to have been included before it.
#include "freertos/task.h"

#include "esp_timer.h"
#include "esp_heap_caps.h"

#include <span>
#include <chrono>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <system_error>

namespace {

constexpr const char *k_policy = "intra-onboard";

// Sized with headroom over the engine's self-route footprint plus the 4 KiB loan-pool message and
// the largest tier buffer. ESP32 services peripheral ISRs on the active task's stack, so the budget
// absorbs worst-case interrupt nesting on top of the deepest plexus path.
constexpr std::uint32_t k_plexus_task_stack = 16384; // bytes (xTaskCreate takes bytes)
constexpr UBaseType_t k_plexus_task_prio    = 5;

using codec_t      = example::message_codec;
using onboard_host = plexus::loopback_host<example::onboard_policy>;
using onboard_node = plexus::loopback_node<example::onboard_policy>;

// Republishes each request on "reply" through a borrowed loan, so the reply leg is zero-copy too.
struct echo_leg
{
    plexus::publisher<codec_t> &reply;

    plexus::subscriber<codec_t> subscribe(onboard_node &node, const codec_t &codec)
    {
        auto on_message = [this](const example::message &req, const plexus::io::message_info &)
        { on_request(req); };
        return plexus::subscriber<codec_t>{node, "request", plexus::typed_subscriber_options{}, std::move(on_message), codec};
    }

    void on_request(const example::message &req)
    {
        auto loan = reply.borrow();
        if(!loan)
            return;
        loan->length        = req.length;
        loan->seq           = req.seq;
        const std::size_t n = req.length <= example::k_max_tier_bytes ? req.length : example::k_max_tier_bytes;
        for(std::size_t i = 0; i < n; ++i)
            loan->buffer[i] = req.buffer[i];
        reply.publish(std::move(loan));
    }
};

// Issues one tier-sized request at a time and records the round trip on the matching reply. Once every
// tier drains it emits the zero-copy witness and the free-heap resource line, then stops issuing.
struct bench_runner
{
    plexus::publisher<codec_t> &request;
    std::shared_ptr<std::atomic<int>> encodes;
    std::size_t tier_index{0};
    std::uint32_t count{0};
    std::uint8_t seq{0};
    std::int64_t sent_us{0};
    bool awaiting{false};
    bool done{false};

    plexus::subscriber<codec_t> subscribe(onboard_node &node, const codec_t &codec)
    {
        auto on_message = [this](const example::message &echo, const plexus::io::message_info &)
        { on_reply(echo); };
        return plexus::subscriber<codec_t>{node, "reply", plexus::typed_subscriber_options{}, std::move(on_message), codec};
    }

    void issue()
    {
        const std::size_t tier = example::k_payload_tiers[tier_index];
        auto loan              = request.borrow();
        if(!loan)
            return;
        loan->length    = static_cast<std::uint32_t>(tier);
        loan->seq       = ++seq;
        loan->buffer[0] = static_cast<std::byte>(seq);
        sent_us         = esp_timer_get_time();
        awaiting        = true;
        request.publish(std::move(loan));
    }

    void on_reply(const example::message &echo)
    {
        if(done || !awaiting || echo.seq != seq)
            return;
        const std::int64_t rtt = esp_timer_get_time() - sent_us;
        awaiting               = false;
        record(rtt);
        advance();
    }

    void record(std::int64_t rtt_us)
    {
        const std::size_t tier = example::k_payload_tiers[tier_index];
        if(count >= example::k_warmup_requests)
            example::emit_sample(k_policy, tier, count - example::k_warmup_requests, rtt_us);
        ++count;
    }

    void advance()
    {
        if(count < example::k_warmup_requests + example::k_sampled_requests)
            return issue();
        count = 0;
        if(++tier_index < example::k_payload_tiers.size())
            return issue();
        done = true;
        example::emit_witness(k_policy, encodes->load());
        example::emit_resource(k_policy, esp_get_free_heap_size());
    }
};

// The node has no transport to poll; the facade's run loop still drains and parks watchdog-safe.
struct idle_poll
{
    void poll() noexcept
    {
    }
};

plexus::node_options bench_options()
{
    using namespace std::chrono_literals;

    plexus::node_options opts;
    opts.name              = "esp32-onboard-bench";
    opts.max_message_bytes = example::k_max_tier_bytes;
    opts.reconnect         = plexus::io::reconnect_options{200ms, 5s, std::nullopt, std::nullopt};
    opts.redial_seed       = 0x0B0AB0DEu;
    return opts;
}

// ex and disc are declared above the host, which borrows them by reference and must not outlive them.
// Every endpoint takes a copy of one codec, so its shared encode counter sees every serialization.
void plexus_task(void *)
{
    plexus::freertos::freertos_executor ex;
    plexus::discovery::static_discovery disc{{}};
    const plexus::node_options opts = bench_options();

    auto host  = std::make_unique<onboard_host>(ex, disc, plexus::node_id_from_name("esp32-onboard-bench"), opts);
    auto &node = host->node();
    codec_t codec;

    plexus::publisher<codec_t> reply_pub{node, "reply", plexus::typed_publisher_options{}, codec};
    echo_leg echo{reply_pub};
    plexus::subscriber<codec_t> request_sub = echo.subscribe(node, codec);

    plexus::publisher<codec_t> request_pub{node, "request", plexus::typed_publisher_options{}, codec};
    bench_runner runner{request_pub, codec.encodes};
    plexus::subscriber<codec_t> reply_sub = runner.subscribe(node, codec);
    runner.issue();

    idle_poll idle;
    plexus::freertos::run(ex, idle);
}

}

extern "C" void app_main()
{
    xTaskCreate(plexus_task, "plexus", k_plexus_task_stack, nullptr, k_plexus_task_prio, nullptr);
}
