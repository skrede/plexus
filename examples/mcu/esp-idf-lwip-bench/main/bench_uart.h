#ifndef HPP_GUARD_EXAMPLES_MCU_ESP_IDF_LWIP_BENCH_MAIN_BENCH_UART_H
#define HPP_GUARD_EXAMPLES_MCU_ESP_IDF_LWIP_BENCH_MAIN_BENCH_UART_H

#include "serial_link.h"

#include "plexus/freertos/uart_channel.h"
#include "plexus/freertos/freertos_timer.h"
#include "plexus/freertos/mcu_byte_owner.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"

#include "plexus/policy.h"
#include "plexus/executor_verbs.h"

#include "plexus/detail/compat.h"

// On target this binds the ESP-IDF driver; a host seam test declares the same surface first.
#if defined(ESP_PLATFORM)
    #include "driver/uart.h"
#endif

#include <array>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace example {

// The serial-cell Policy triple: identical to the freertos policy except byte_channel_type binds
// to the real uart_channel.
struct bench_uart_policy : plexus::executor_verbs<plexus::freertos::freertos_executor>
{
    using byte_channel_type = plexus::freertos::uart_channel;
    using timer_type        = plexus::freertos::freertos_timer;
    using byte_owner        = plexus::freertos::mcu_byte_owner;
};

static_assert(plexus::Policy<bench_uart_policy>, "bench_uart_policy must satisfy Policy");

inline constexpr std::size_t k_uart_rx_ring = 8 * 1024;

// The serial link baud is a build define (default 115200) so the runner can sweep the line rate; the host
// serial_bench_host must be launched at the SAME baud (its @baud endpoint), or the framing desyncs.
#ifndef BENCH_BAUD
    #define BENCH_BAUD 115200
#endif

// The plexus serial link rides UART1 so the console stays on UART0: the bench emits its
// machine-parseable sample lines on the console while the framed plexus bytes flow over a separate
// pair of pads to a second USB-serial adapter on the host. UART0 is never shared with the link.
inline constexpr uart_port_t k_link_uart = UART_NUM_1;
// The Olimex ESP32-POE drives its Ethernet PHY clock from GPIO17, so the link uses GPIO5/4; GPIO5 straps high, as an idle UART line is.
inline constexpr int k_link_tx_gpio = 5;
inline constexpr int k_link_rx_gpio = 4;

// The on-device serial connector for the bench cell: a point-to-point UART implements
// transport_backend directly, both verbs collapsing to install-driver-and-deliver-ONE-channel. The
// device is the handshake initiator (its bench drive() dials "serial:uart1"); the host echo peer is
// the responder (it listens on the second adapter).
class bench_uart_transport
{
public:
    explicit bench_uart_transport(plexus::freertos::freertos_executor &ex)
        : m_ex(ex)
        , m_installed(false)
        , m_channel(nullptr)
    {
    }

    bench_uart_transport(const bench_uart_transport &)            = delete;
    bench_uart_transport &operator=(const bench_uart_transport &) = delete;

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<plexus::freertos::uart_channel>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }

    void on_dialed(plexus::detail::move_only_function<void(std::unique_ptr<plexus::freertos::uart_channel>, const plexus::io::endpoint &)> cb)
    {
        m_on_dialed_cb = std::move(cb);
    }

    void on_dial_failed(plexus::detail::move_only_function<void(const plexus::io::endpoint &, plexus::io::io_error)> cb)
    {
        m_on_dial_failed_cb = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(plexus::io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    void listen(const plexus::io::endpoint &)
    {
        open_driver();
        if(m_on_accepted_cb)
            m_on_accepted_cb(mint_channel());
    }

    void dial(const plexus::io::endpoint &ep)
    {
        open_driver();
        if(m_on_dialed_cb)
            m_on_dialed_cb(mint_channel(), ep);
    }

    void poll()
    {
        if(m_channel)
            m_channel->poll();
    }

    // The CRC-mismatch RX drop count, not a congestion shed: the serial one-way headline is the
    // host-delivered rate, and this is the diagnostic counter the drive reports as offered - dropped().
    std::uint32_t dropped() const noexcept
    {
        return m_channel ? static_cast<std::uint32_t>(m_channel->dropped_count()) : 0;
    }

    void close()
    {
        if(m_installed)
        {
            uart_driver_delete(k_link_uart);
            m_installed = false;
        }
    }

    static constexpr std::array<std::string_view, 1> mux_schemes{"serial"};
    static constexpr plexus::io::transport_kind mux_tier = plexus::io::transport_kind::local;

private:
    plexus::freertos::freertos_executor &m_ex;
    bool m_installed;
    plexus::freertos::uart_channel *m_channel;
    plexus::detail::move_only_function<void(std::unique_ptr<plexus::freertos::uart_channel>)> m_on_accepted_cb;
    plexus::detail::move_only_function<void(std::unique_ptr<plexus::freertos::uart_channel>, const plexus::io::endpoint &)> m_on_dialed_cb;
    plexus::detail::move_only_function<void(const plexus::io::endpoint &, plexus::io::io_error)> m_on_dial_failed_cb;
    plexus::detail::move_only_function<void(plexus::io::io_error)> m_on_error_cb;

    std::unique_ptr<plexus::freertos::uart_channel> mint_channel()
    {
        auto ch   = std::make_unique<plexus::freertos::uart_channel>(k_link_uart, m_ex, k_bench_link_max_payload, k_uart_rx_ring);
        m_channel = ch.get();
        ch->on_shutdown(
            [this, minted = ch.get()]
            {
                if(m_channel == minted)
                    m_channel = nullptr;
            });
        return ch;
    }

    void open_driver()
    {
        if(m_installed)
            return;
        const uart_config_t cfg{
            .baud_rate           = BENCH_BAUD,
            .data_bits           = UART_DATA_8_BITS,
            .parity              = UART_PARITY_DISABLE,
            .stop_bits           = UART_STOP_BITS_1,
            .flow_ctrl           = UART_HW_FLOWCTRL_DISABLE,
            .rx_flow_ctrl_thresh = 0,
            .source_clk          = UART_SCLK_DEFAULT,
            .flags               = {},
        };
        uart_param_config(k_link_uart, &cfg);
        uart_set_pin(k_link_uart, k_link_tx_gpio, k_link_rx_gpio, UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE);
        uart_driver_install(k_link_uart, k_uart_rx_ring, 0, 0, nullptr, 0);
        m_installed = true;
    }
};

static_assert(plexus::io::transport_backend<example::bench_uart_transport, example::bench_uart_policy>,
              "bench_uart_transport must satisfy transport_backend — check listen/dial/on_* surface");

}

#endif
