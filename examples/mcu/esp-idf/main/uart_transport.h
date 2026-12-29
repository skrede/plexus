#ifndef HPP_GUARD_EXAMPLES_MCU_ESP_IDF_MAIN_UART_TRANSPORT_H
#define HPP_GUARD_EXAMPLES_MCU_ESP_IDF_MAIN_UART_TRANSPORT_H

// Example-side glue for the on-device serial link: a thin transport that opens UART0 and
// delivers a channel to the node engine, a fresh one each time the last closes. It and the
// uart_policy binding live in the EXAMPLE component (never in lib/) ON PURPOSE — the only
// compiled comms-library leaf stays the uart_channel; the binding + transport keep the
// engine-edit blast radius minimal. The transport mirrors the host serial_transport's
// no-acceptor point-to-point shape.

#include "serial_link.h"
#include "uart_policy.h"

#include "plexus/freertos/uart_channel.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"

#include "plexus/io/detail/transport_sinks.h"

#include "plexus/detail/compat.h"

// On target this binds the ESP-IDF driver; a host seam test declares the same surface first.
#if defined(ESP_PLATFORM)
    #include "driver/uart.h"
#endif

#include <array>
#include <memory>
#include <cstddef>
#include <utility>
#include <string_view>

namespace example {

// The RX ring is sized to the driver install below; its ceiling is the channel's overrun probe threshold.
inline constexpr std::size_t k_rx_ring_bytes = 2048;

// The ESP32 UART0 default pads (U0TXD/U0RXD), set explicitly: under CONSOLE_NONE the IDF
// driver finds no routed RX pin and ties RX to a constant logic-1 (a break-detect
// workaround), deafening the link. Routing RX to a real pad restores input and skips it.
inline constexpr int k_uart0_tx_gpio = 1;
inline constexpr int k_uart0_rx_gpio = 3;

// The on-device serial connector. A UART is point-to-point: there is no acceptor and no
// async connect, so this implements transport_backend DIRECTLY and both verbs collapse to
// install-driver-and-deliver-a-channel — listen via on_accepted, and again from poll() each
// time that channel closes, dial once via on_dialed carrying the endpoint. By
// convention the dialing end drives the handshake request; this device listens and the
// host gate dials. close() stops the re-delivery and releases the driver.
class uart_transport : protected plexus::io::detail::transport_sinks<plexus::freertos::uart_channel>
{
public:
    explicit uart_transport(plexus::freertos::freertos_executor &ex, uart_port_t port = UART_NUM_0)
        : transport_sinks([&ex](plexus::detail::move_only_function<void()> fn)
                          { ex.post(std::move(fn)); })
        , m_ex(ex)
        , m_port(port)
        , m_installed(false)
        , m_listening(false)
        , m_channel(nullptr)
    {
    }

    uart_transport(const uart_transport &)            = delete;
    uart_transport &operator=(const uart_transport &) = delete;

    ~uart_transport()
    {
        unlink();
    }

    using transport_sinks::on_accepted;
    using transport_sinks::on_closed;
    using transport_sinks::on_dial_failed;
    using transport_sinks::on_dialed;
    using transport_sinks::on_error;

    // A listen opens the port with no acceptor: each channel arrives via on_accepted.
    plexus::io::listen_result listen(const plexus::io::endpoint &ep)
    {
        m_listening = true;
        open_driver();
        if(accepted_sink())
            accepted_sink()(mint_channel());
        return plexus::io::bound_endpoint{ep, 0, false};
    }

    // A dial delivers the same single channel, carrying the endpoint back as the engine's
    // correlation key (the convention the host gate's dial side mirrors).
    void dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        open_driver();
        if(dialed_sink())
            dialed_sink()(mint_channel(), ep, token);
    }

    // A dial completes inside dial(), so there is never one to cancel.
    void cancel_dial(const plexus::io::endpoint &, plexus::io::dial_token = {})
    {
    }

    void set_accept_config(const plexus::io::accept_config &)
    {
    }

    // The cooperative RX step the super-loop drives once per iteration. The engine owns the
    // delivered channel (it moved the unique_ptr into a session), but the MCU channel's poll
    // — uart_read_bytes(...,0) -> decorator.feed -> on_data -> engine — is a same-task step
    // the generic engine does not arm (the host channels self-arm async reads). So the
    // transport keeps a NON-OWNING handle to the channel it minted and forwards the poll. The
    // channel's shutdown hook clears the handle when the channel closes or is destroyed unclosed.
    void poll()
    {
        if(!m_channel && m_listening && accepted_sink())
            accepted_sink()(mint_channel());
        if(m_channel)
            m_channel->poll();
    }

    // Release the driver; the delivered channel has stopped touching the port by teardown.
    void close()
    {
        m_listening = false;
        if(m_installed)
        {
            uart_driver_delete(m_port);
            m_installed = false;
        }
        notify_closed();
    }

    // The scheme + locality tier: a directly-attached point-to-point UART is the most-local
    // link, serving the "serial" scheme — the same advertisement as the host serial_transport.
    static constexpr std::array<std::string_view, 1> mux_schemes{"serial"};
    static constexpr plexus::io::transport_kind mux_tier = plexus::io::transport_kind::local;

private:
    plexus::freertos::freertos_executor &m_ex;
    uart_port_t m_port;
    bool m_installed;
    bool m_listening;
    plexus::freertos::uart_channel *m_channel;

    // Construct a channel, record a non-owning handle for poll(), then hand ownership to the
    // caller (the engine moves it into a session). The raw handle never owns.
    std::unique_ptr<plexus::freertos::uart_channel> mint_channel()
    {
        unlink();
        auto ch   = std::make_unique<plexus::freertos::uart_channel>(m_port, m_ex, k_gate_link_max_payload, k_rx_ring_bytes);
        m_channel = ch.get();
        ch->on_shutdown(
            [this, minted = ch.get()]
            {
                if(m_channel == minted)
                    m_channel = nullptr;
            });
        return ch;
    }

    void unlink()
    {
        if(m_channel)
            m_channel->on_shutdown(nullptr);
    }

    // Install the ISR-fed RX ring (above the 128-byte hw FIFO) and apply 8N1 @115200 with
    // flow control off — plexus owns UART0 (console NONE), single cable, no spare flow pins.
    // tx_buffer_size==0 makes uart_write_bytes synchronous (deterministic for this example).
    void open_driver()
    {
        if(m_installed)
            return;
        const uart_config_t cfg{
            .baud_rate           = 115200,
            .data_bits           = UART_DATA_8_BITS,
            .parity              = UART_PARITY_DISABLE,
            .stop_bits           = UART_STOP_BITS_1,
            .flow_ctrl           = UART_HW_FLOWCTRL_DISABLE,
            .rx_flow_ctrl_thresh = 0,
            .source_clk          = UART_SCLK_DEFAULT,
            .flags               = {},
        };
        uart_param_config(m_port, &cfg);
        uart_set_pin(m_port, k_uart0_tx_gpio, k_uart0_rx_gpio, UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE);
        uart_driver_install(m_port, k_rx_ring_bytes, 0, 0, nullptr, 0);
        m_installed = true;
    }
};

static_assert(plexus::io::transport_backend<example::uart_transport, example::uart_policy>, "uart_transport must satisfy transport_backend — check listen/dial/on_* surface");

}

#endif
