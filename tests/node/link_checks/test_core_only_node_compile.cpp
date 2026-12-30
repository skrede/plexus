// The UART-only node compile gate: a single non-shm transport leaf composed into the full node
// facade, built with plexus-shm OFF the include path (this target links plexus::plexus +
// plexus::core alone). The proof is STRUCTURAL — it must BUILD and LINK naming no shm:: symbol; a
// facade reaching an shm header on this plain pack would fail header-not-found. The publisher
// declared below carries a typed per-topic same-host geometry, proving that override is a core
// type that compiles with no shm header in scope.

#include "plexus/node.h"
#include "plexus/policy.h"
#include "plexus/node_id.h"
#include "plexus/publisher.h"
#include "plexus/node_options.h"
#include "plexus/executor_verbs.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/byte_channel.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/same_host_geometry.h"

#include "plexus/wire/close_cause.h"

#include "plexus/testing/closed_once.h"

#include <span>
#include <deque>
#include <chrono>
#include <memory>
#include <cstddef>
#include <utility>
#include <system_error>

namespace uart_gate {

namespace pio = plexus::io;

// A no-op byte_channel over the serial link: every member the byte_channel concept names, inert.
class uart_channel
{
public:
    void send(std::span<const std::byte>)
    {
    }

    void close()
    {
    }

    pio::endpoint remote_endpoint() const
    {
        return {};
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)>)
    {
    }

    void on_closed(plexus::detail::move_only_function<void()>)
    {
    }

    void on_error(plexus::detail::move_only_function<void(pio::io_error)>)
    {
    }

    void on_protocol_close(plexus::detail::move_only_function<void(plexus::wire::close_cause)>)
    {
    }
};

// A cooperative step-executor the node borrows by reference: post() queues, pump() drains one.
class uart_executor
{
public:
    void post(plexus::detail::move_only_function<void()> fn)
    {
        m_queue.push_back(std::move(fn));
    }

    bool post_from_thread(plexus::detail::move_only_function<void()> fn)
    {
        post(std::move(fn));
        return true;
    }

    bool running_in_this_thread() const noexcept
    {
        return true;
    }

    bool inside_executor() const noexcept
    {
        return false;
    }

    void release_driver() noexcept
    {
    }

    bool pump()
    {
        if(m_queue.empty())
            return false;
        auto fn = std::move(m_queue.front());
        m_queue.pop_front();
        fn();
        return true;
    }

private:
    std::deque<plexus::detail::move_only_function<void()>> m_queue;
};

// A timer the Policy needs but the proof never fires: the three verbs + the two required ctors.
class uart_timer
{
public:
    explicit uart_timer(uart_executor &)
    {
    }

    uart_timer(uart_executor &ex, std::error_code &)
            : uart_timer(ex)
    {
    }

    void expires_after(std::chrono::milliseconds)
    {
    }

    void async_wait(plexus::detail::move_only_function<void(std::error_code)> cb)
    {
        m_handler_cb = std::move(cb);
    }

    void cancel()
    {
    }

private:
    plexus::detail::move_only_function<void(std::error_code)> m_handler_cb;
};

// The UART Policy: the step-executor by reference, the no-op channel, the inert timer, the
// shared_ptr byte_owner.
struct uart_policy : plexus::executor_verbs<uart_executor>
{
    using byte_channel_type = uart_channel;
    using timer_type        = uart_timer;
    using byte_owner        = std::shared_ptr<const void>;
};

// The single non-shm transport leaf: a serial connector whose verbs are inert.
class uart_transport
{
public:
    pio::listen_result listen(const pio::endpoint &ep)
    {
        return pio::bound_endpoint{ep, 0, false};
    }

    void dial(const pio::endpoint &, pio::dial_token = {})
    {
    }

    void cancel_dial(const pio::endpoint &, pio::dial_token = {})
    {
    }

    void close()
    {
        m_closed.fire();
    }

    void set_accept_config(const pio::accept_config &)
    {
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_closed.install(std::move(cb));
    }

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<uart_channel>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }

    void on_dialed(plexus::detail::move_only_function<void(std::unique_ptr<uart_channel>, const pio::endpoint &, pio::dial_token)> cb)
    {
        m_on_dialed_cb = std::move(cb);
    }

    void on_dial_failed(plexus::detail::move_only_function<void(const pio::endpoint &, pio::io_error, pio::dial_token)> cb)
    {
        m_on_dial_failed_cb = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(pio::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

private:
    plexus::testing::closed_once m_closed;
    plexus::detail::move_only_function<void(std::unique_ptr<uart_channel>)> m_on_accepted_cb;
    plexus::detail::move_only_function<void(std::unique_ptr<uart_channel>, const pio::endpoint &, pio::dial_token)> m_on_dialed_cb;
    plexus::detail::move_only_function<void(const pio::endpoint &, pio::io_error, pio::dial_token)> m_on_dial_failed_cb;
    plexus::detail::move_only_function<void(pio::io_error)> m_on_error_cb;
};

static_assert(plexus::Policy<uart_policy>, "uart_policy must satisfy Policy");
static_assert(pio::transport_backend<uart_transport, uart_policy>, "uart_transport must satisfy transport_backend");

}

int main()
{
    using node_t = plexus::node<uart_gate::uart_policy, uart_gate::uart_transport>;

    uart_gate::uart_executor ex;
    uart_gate::uart_transport transport;
    plexus::discovery::static_discovery disc{{}};

    plexus::node_id self{};
    self[0] = std::byte{0x01};

    plexus::node_options opts;
    node_t node{ex, disc, self, transport, opts};

    // A pack with no shm member ignores the geometry; the typed override still crosses the declare seam.
    plexus::publisher<void> telemetry{node, "telemetry", {}, false, plexus::io::same_host_geometry{1u, plexus::io::ring_geometry_mode::reliable_preserving}};
    (void)telemetry;

    return 0;
}
