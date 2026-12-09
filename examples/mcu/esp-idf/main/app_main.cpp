// A node over the real UART link that samples the BOOT button and publishes the reading. The pin read
// and its driver/gpio.h include live only in this example, never in lib/: plexus sees opaque bytes.
// The node is heap-allocated once at setup so the task stack need not carry the engine. plexus owns
// UART0 (console NONE); the framing layer's magic-byte resync absorbs the boot-ROM preamble.

#include "serial_link.h"
#include "uart_transport.h"

#include "plexus/node.h"
#include "plexus/publisher.h"
#include "plexus/node_options.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/freertos/device_runtime.h"
#include "plexus/freertos/freertos_timer.h"
#include "plexus/freertos/freertos_executor.h"

#include "freertos/FreeRTOS.h"
// task.h requires FreeRTOS.h to have been included before it.
#include "freertos/task.h"

#include "driver/gpio.h"

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <cstddef>
#include <optional>
#include <system_error>

namespace {

// GPIO0 is the BOOT button: released = 1, pressed = 0, a deterministic level for a reproducible gate assert.
constexpr gpio_num_t k_sample_pin = GPIO_NUM_0;

// The handshake and the telemetry publish under live host traffic peak the task at ~7.3 KB (measured stack
// high-water on an ESP32-D0WD-V3), so 12 KB keeps ~40% for the peripheral ISRs ESP32 runs on the active task's stack.
constexpr std::uint32_t k_plexus_task_stack = 12288; // bytes (ESP-IDF xTaskCreate takes bytes)
constexpr UBaseType_t k_plexus_task_prio    = 5;

void configure_sample_pin()
{
    const gpio_config_t cfg{
        .pin_bit_mask = 1ULL << k_sample_pin,
        .mode         = GPIO_MODE_INPUT,
        .pull_up_en   = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type    = GPIO_INTR_DISABLE,
    };
    gpio_config(&cfg);
}

std::array<std::byte, 1> sample_reading()
{
    const int level = gpio_get_level(k_sample_pin);
    return {static_cast<std::byte>(level & 0xff)};
}

// arm() installs a fresh handler each cycle that samples, publishes and re-arms, because each
// async_wait move-constructs a new handler and a move-only handler cannot be copied into the next wait.
struct sample_loop
{
    plexus::freertos::freertos_timer &timer;
    plexus::publisher<void> &topic;

    void arm()
    {
        timer.expires_after(std::chrono::milliseconds{1000});
        timer.async_wait(
            [this](std::error_code)
            {
                const auto reading = sample_reading();
                topic.publish(std::span<const std::byte>{reading});
                arm();
            });
    }
};

plexus::node_options telemetry_options()
{
    using namespace std::chrono_literals;

    plexus::node_options opts;
    opts.name              = "esp32-telemetry";
    opts.max_message_bytes = example::k_gate_link_max_payload;
    opts.reconnect         = plexus::io::reconnect_options{200ms, 5s, std::nullopt, std::nullopt};
    opts.redial_seed       = 0x32C0DE;
    return opts;
}

// ex, transport, disc and opts are declared above the node, which borrows them by reference and must
// not outlive them.
void plexus_task(void *)
{
    plexus::freertos::freertos_executor ex;
    example::uart_transport transport{ex};
    // The serial link is the only peer, so the discovery table is empty.
    plexus::discovery::static_discovery disc{{}};
    const plexus::node_options opts = telemetry_options();

    auto node = std::make_unique<plexus::node<example::uart_policy, example::uart_transport>>(ex, disc, "esp32-telemetry", transport, opts);
    // The device listens; by convention the dialing host gate drives the handshake.
    node->listen({"serial", "uart0"});

    plexus::publisher<void> telemetry{*node, "telemetry"};
    plexus::freertos::freertos_timer timer(ex);
    sample_loop loop{timer, telemetry};
    configure_sample_pin();
    loop.arm();

    // The facade polls the UART, drains the executor and parks watchdog-safe; it never returns.
    plexus::freertos::run(ex, transport);
}

}

extern "C" void app_main()
{
    xTaskCreate(plexus_task, "plexus", k_plexus_task_stack, nullptr, k_plexus_task_prio, nullptr);
}
