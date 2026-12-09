// A node over the real UART link that produces a typed topic, consumes the host's, and publishes back
// the type name it enumerates for the host's topic, so the host gate asserts the device's view without
// a console. The enumeration surface is the same core headers the host compiles, selected by template
// parameter, never by a platform #ifdef. The node is heap-allocated once at setup so the task stack
// need not carry the engine.

#include "serial_link.h"
#include "uart_transport.h"
#include "topic_graph_types.h"

#include "plexus/node.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/node_options.h"

#include "plexus/graph/topic_record.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/message_info.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/freertos/device_runtime.h"
#include "plexus/freertos/freertos_timer.h"
#include "plexus/freertos/freertos_executor.h"

#include "freertos/FreeRTOS.h"
// task.h requires FreeRTOS.h to have been included before it.
#include "freertos/task.h"

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <system_error>

namespace {

// The handshake, the topic exchange and the table sweep under live host traffic peak the task at ~7.9 KB (measured
// stack high-water on an ESP32-D0WD-V3), so 12 KB keeps ~35% for the peripheral ISRs ESP32 runs on the active task's stack.
constexpr std::uint32_t k_plexus_task_stack = 12288; // bytes (ESP-IDF xTaskCreate takes bytes)
constexpr UBaseType_t k_plexus_task_prio    = 5;

// The device sits on both its own topics and the host's, so the sweep must hold every edge the
// four-topic composition can produce before the report can trust a miss to be a real miss.
constexpr std::size_t k_edge_scratch = 8;

using device_node = plexus::node<plexus::bounded<example::uart_policy, 2, 4>, example::uart_transport>;

// An empty reported name means the device enumerates no such producer, which the host gate reads as a
// propagation miss rather than a timeout. arm() installs a fresh handler each cycle because each
// async_wait move-constructs a new handler and a move-only handler cannot be copied into the next wait.
struct report_loop
{
    plexus::freertos::freertos_timer &timer;
    device_node &node;
    plexus::publisher<example::reading_codec> &telemetry;
    plexus::publisher<void> &report;
    std::uint32_t next{};

    void arm()
    {
        timer.expires_after(std::chrono::milliseconds{500});
        timer.async_wait(
            [this](std::error_code)
            {
                telemetry.publish(example::counter{next++});
                publish_view();
                arm();
            });
    }

    void publish_view()
    {
        std::array<plexus::graph::topic_record, k_edge_scratch> edges{};
        const auto type_name = example::declared_type_of(node, example::k_host_topic, plexus::graph::topic_role::publisher,
                                                         std::span<plexus::graph::topic_record>{edges});
        report.publish(std::as_bytes(std::span<const char>{type_name.data(), type_name.size()}));
    }
};

plexus::node_options topic_graph_options()
{
    using namespace std::chrono_literals;

    plexus::node_options opts;
    opts.name              = "esp32-topic-graph";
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
    const plexus::node_options opts = topic_graph_options();

    auto node = std::make_unique<device_node>(ex, disc, "esp32-topic-graph", transport, opts);
    // The device listens; by convention the dialing host gate drives the handshake.
    node->listen({"serial", "uart0"});

    plexus::publisher<example::reading_codec> telemetry{*node, example::k_device_topic};
    plexus::publisher<void> report{*node, example::k_report_topic};
    plexus::subscriber<example::command_codec> commands{*node, example::k_host_topic, [](const example::counter &, const plexus::io::message_info &) {}};

    plexus::freertos::freertos_timer timer(ex);
    report_loop loop{timer, *node, telemetry, report};
    loop.arm();

    // The facade polls the UART, drains the executor and parks watchdog-safe; it never returns.
    plexus::freertos::run(ex, transport);
}

}

extern "C" void app_main()
{
    xTaskCreate(plexus_task, "plexus", k_plexus_task_stack, nullptr, k_plexus_task_prio, nullptr);
}
