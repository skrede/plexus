// A single node whose only transport is the intra-node self-route: it publishes a counter to its own
// subscriber, delivered on the next executor drain with no peripheral and no wire. The node is
// heap-allocated once at setup so the task stack need not carry the engine.

#include "onboard_policy.h"

#include "plexus/expected.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/wire_bytes.h"
#include "plexus/typed_codec.h"
#include "plexus/node_options.h"
#include "plexus/loopback_node.h"

#include "plexus/graph/participant_record.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/io/message_info.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/freertos/device_runtime.h"
#include "plexus/freertos/freertos_timer.h"
#include "plexus/freertos/freertos_executor.h"

#include "freertos/FreeRTOS.h"
// task.h requires FreeRTOS.h to have been included before it.
#include "freertos/task.h"

#include "esp_log.h"

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <system_error>

namespace {

constexpr const char *k_tag = "plexus-onboard";

// The self-route publish and delivery peak the task at ~7.3 KB (measured stack high-water on an ESP32-D0WD-V3),
// so 12 KB keeps ~40% for the peripheral ISRs ESP32 runs on the active task's stack.
constexpr std::uint32_t k_plexus_task_stack = 12288; // bytes (ESP-IDF xTaskCreate takes bytes)
constexpr UBaseType_t k_plexus_task_prio    = 5;

using onboard_host = plexus::loopback_host<example::onboard_policy>;

struct reading
{
    std::uint32_t count{};
};

// The self-route delivers the object by address, so encode() and decode() never run here; they exist
// to satisfy the typed_codec concept.
struct reading_codec
{
    using value_type = reading;

    plexus::wire_bytes<> encode(const reading &v) const
    {
        auto owner = std::make_shared<std::array<std::byte, 4>>();
        for(int i = 0; i < 4; ++i)
            (*owner)[i] = static_cast<std::byte>((v.count >> (8 * i)) & 0xff);
        std::span<const std::byte> view{owner->data(), owner->size()};
        return plexus::wire_bytes<>{view, std::move(owner)};
    }

    plexus::expected<void, std::error_code> decode(std::span<const std::byte> bytes, reading &out) const
    {
        if(bytes.size() != 4)
            return plexus::expected<void, std::error_code>{plexus::unexpect, std::make_error_code(std::errc::invalid_argument)};
        std::uint32_t v = 0;
        for(int i = 0; i < 4; ++i)
            v |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(bytes[i])) << (8 * i);
        out.count = v;
        return {};
    }

    plexus::type_identity type_info() const
    {
        return {0x0B0A0D70u, "reading"};
    }
};

static_assert(plexus::typed_codec<reading_codec>);

// arm() installs a fresh handler each cycle that publishes and re-arms, because each async_wait
// move-constructs a new handler and a move-only handler cannot be copied into the next wait.
struct publish_loop
{
    plexus::freertos::freertos_timer &timer;
    plexus::publisher<reading_codec> &topic;
    std::uint32_t next{};

    void arm()
    {
        timer.expires_after(std::chrono::milliseconds{1000});
        timer.async_wait(
            [this](std::error_code)
            {
                topic.publish(reading{next++});
                arm();
            });
    }
};

// The node has no transport to poll; the facade's run loop still drains and parks watchdog-safe.
struct idle_poll
{
    void poll() noexcept
    {
    }
};

plexus::node_options onboard_options()
{
    using namespace std::chrono_literals;

    plexus::node_options opts;
    opts.name = "esp32-onboard";
    // The self-route payload is a 4-byte counter; a PC-sized default would over-provision the loan pools.
    opts.max_message_bytes = 64;
    // The self-route never dials, so this cadence and seed are inert; they stay to show the knobs.
    opts.reconnect   = plexus::io::reconnect_options{200ms, 5s, std::nullopt, std::nullopt};
    opts.redial_seed = 0x0B0AC0DEu;
    return opts;
}

void report_participants(plexus::loopback_node<example::onboard_policy> &node, std::span<plexus::graph::participant_record> peers)
{
    const auto snapshot = node.participants(peers);
    ESP_LOGI(k_tag, "onboard participants snapshot: count=%u truncated=%d", static_cast<unsigned>(snapshot.count), static_cast<int>(snapshot.truncated));
}

void on_reading(const reading &v, const plexus::io::message_info &)
{
    ESP_LOGI(k_tag, "onboard self-delivery: count=%u", static_cast<unsigned>(v.count));
    ESP_LOGI(k_tag, "onboard stack_hwm=%u", static_cast<unsigned>(uxTaskGetStackHighWaterMark(nullptr)));
}

// ex and disc are declared above the host, which borrows them by reference and must not outlive them.
void plexus_task(void *)
{
    plexus::freertos::freertos_executor ex;
    plexus::discovery::static_discovery disc{{}};
    const plexus::node_options opts = onboard_options();

    auto host  = std::make_unique<onboard_host>(ex, disc, plexus::node_id_from_name("esp32-onboard"), opts);
    auto &node = host->node();

    std::array<plexus::graph::participant_record, 4> peers{};
    report_participants(node, peers);

    plexus::subscriber<reading_codec> sub{node, "telemetry", on_reading};
    plexus::publisher<reading_codec> pub{node, "telemetry"};
    plexus::freertos::freertos_timer timer(ex);
    publish_loop loop{timer, pub};
    loop.arm();

    idle_poll idle;
    plexus::freertos::run(ex, idle);
}

}

extern "C" void app_main()
{
    xTaskCreate(plexus_task, "plexus", k_plexus_task_stack, nullptr, k_plexus_task_prio, nullptr);
}
