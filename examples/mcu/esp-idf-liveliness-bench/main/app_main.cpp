// On-hardware liveliness numerics sweep for the fixed-capacity peer-liveliness arbiter. For each
// cell in heartbeat_interval x heartbeat_miss_limit it drives a peer that heartbeats at real
// esp_timer boundaries to a steady alive verdict, then goes silent while the arbiter is evaluated on
// a fixed tick, and measures the wall time from the last heartbeat to the lost verdict (detection
// latency) plus any alive/lost oscillation (flaps). Each cell runs multiple times. One result line
// per run is written to UART2 (telemetry, GPIO5/GPIO4) and to the UART0 console; the host parses
// the telemetry, takes the per-cell median latency, and checks flaps == 0.

#include "sweep_cell.h"

#include "freertos/FreeRTOS.h"
// task.h requires FreeRTOS.h to have been included before it.
#include "freertos/task.h"

#include "driver/uart.h"

#include "esp_log.h"
#include "esp_heap_caps.h"

#include <span>
#include <array>
#include <cstdio>
#include <cstdint>
#include <cstring>

namespace {

constexpr const char *k_tag = "plexus-liveliness";

constexpr uart_port_t k_tlm_uart = UART_NUM_2;
// The Olimex ESP32-POE drives its Ethernet PHY clock from GPIO17, so the telemetry uses GPIO5/4; GPIO5 straps high, as an idle UART line is.
constexpr int k_tlm_tx   = 5;
constexpr int k_tlm_rx   = 4;
constexpr int k_tlm_baud = 115200;

constexpr std::array<std::uint32_t, 3> k_intervals_ms{50, 100, 200};
constexpr std::array<std::uint32_t, 3> k_miss_limits{3, 5, 8};
constexpr int k_runs_per_cell = 3;

void tlm_open()
{
    const uart_config_t cfg{
        .baud_rate           = k_tlm_baud,
        .data_bits           = UART_DATA_8_BITS,
        .parity              = UART_PARITY_DISABLE,
        .stop_bits           = UART_STOP_BITS_1,
        .flow_ctrl           = UART_HW_FLOWCTRL_DISABLE,
        .rx_flow_ctrl_thresh = 0,
        .source_clk          = UART_SCLK_DEFAULT,
        .flags               = {},
    };
    uart_param_config(k_tlm_uart, &cfg);
    uart_set_pin(k_tlm_uart, k_tlm_tx, k_tlm_rx, UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE);
    uart_driver_install(k_tlm_uart, 1024, 1024, 0, nullptr, 0);
}

void tlm_line(const char *line)
{
    uart_write_bytes(k_tlm_uart, line, std::strlen(line));
    uart_write_bytes(k_tlm_uart, "\r\n", 2);
    ESP_LOGI(k_tag, "%s", line);
}

void tlm_heap(std::span<char> line, const char *phase)
{
    std::snprintf(line.data(), line.size(), "SWEEP %s heap_free=%u", phase, static_cast<unsigned>(esp_get_free_heap_size()));
    tlm_line(line.data());
}

void tlm_cell(std::span<char> line, std::uint32_t interval_ms, std::uint32_t miss, int run, const example::run_result &r)
{
    std::snprintf(line.data(), line.size(), "cell interval=%u miss=%u run=%d latency_ms=%lld flaps=%d", static_cast<unsigned>(interval_ms),
                  static_cast<unsigned>(miss), run, static_cast<long long>(r.latency_ms), r.flaps);
    tlm_line(line.data());
}

void sweep_task(void *)
{
    tlm_open();
    vTaskDelay(pdMS_TO_TICKS(300));

    char line[160];
    tlm_heap(line, "START");
    for(std::uint32_t interval_ms : k_intervals_ms)
        for(std::uint32_t miss : k_miss_limits)
            for(int run = 0; run < k_runs_per_cell; ++run)
                tlm_cell(line, interval_ms, miss, run, example::run_cell(interval_ms, miss));
    tlm_heap(line, "DONE");

    for(;;)
        vTaskDelay(pdMS_TO_TICKS(1000));
}

}

extern "C" void app_main()
{
    xTaskCreate(sweep_task, "sweep", 8192, nullptr, 5, nullptr);
}
