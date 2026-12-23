#ifndef HPP_GUARD_PLEXUS_IO_DECORATING_TRANSPORT_H
#define HPP_GUARD_PLEXUS_IO_DECORATING_TRANSPORT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"

#include "plexus/detail/compat.h"

#include <chrono>
#include <memory>
#include <cstdint>
#include <utility>

namespace plexus::io {

// An Inner policy whose byte_channel_type is Decorator over Inner's: the engine over it mints decorated
// channels, so the decorator is present by type from the mint point, with no runtime branch.
template<typename Inner, template<typename> class Decorator>
struct decorating_policy
{
    using executor_type     = typename Inner::executor_type;
    using byte_channel_type = Decorator<typename Inner::byte_channel_type>;
    using timer_type        = typename Inner::timer_type;
    using byte_owner        = typename Inner::byte_owner;

    static void post(executor_type ex, plexus::detail::move_only_function<void()> fn)
    {
        Inner::post(ex, std::move(fn));
    }

    static bool post_from_thread(executor_type ex, plexus::detail::move_only_function<void()> fn)
    {
        return Inner::post_from_thread(ex, std::move(fn));
    }

    static bool running_in_this_thread(executor_type ex)
    {
        return Inner::running_in_this_thread(ex);
    }

    static bool inside_executor(executor_type ex)
    {
        return Inner::inside_executor(ex);
    }

    static void release_driver(executor_type ex)
    {
        Inner::release_driver(ex);
    }
};

namespace detail {

// C++20 has no requires-clause on a static data member, so a constrained base carries the forward.
template<typename T>
struct forwarded_schemes
{
};

template<typename T>
    requires requires { T::mux_schemes; }
struct forwarded_schemes<T>
{
    static constexpr auto mux_schemes = T::mux_schemes;
};

}

// Drives a borrowed Inner transport and, at the on_dialed / on_accepted mint point, moves each bare channel
// into a Decorator and forwards the decorated channel up.
template<typename InnerTransport, typename Inner, template<typename> class Decorator>
class decorating_transport : public detail::forwarded_schemes<InnerTransport>
{
public:
    using inner_channel_type = typename Inner::byte_channel_type;
    using channel_type       = Decorator<inner_channel_type>;

    explicit decorating_transport(InnerTransport &inner)
            : m_inner(inner)
    {
        static_assert(transport_verbs<InnerTransport, inner_channel_type>, "decorating_transport's inner transport must satisfy transport_verbs over the channel the decorator wraps");
    }

    decorating_transport(const decorating_transport &)            = delete;
    decorating_transport &operator=(const decorating_transport &) = delete;

    ~decorating_transport()
    {
        m_inner.on_accepted(nullptr);
        m_inner.on_dialed(nullptr);
    }

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
        if(!m_on_accepted_cb)
            return m_inner.on_accepted(nullptr);
        m_inner.on_accepted([this](std::unique_ptr<inner_channel_type> ch) { m_on_accepted_cb(std::make_unique<channel_type>(std::move(ch))); });
    }

    void on_dialed(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>, const endpoint &)> cb)
    {
        m_on_dialed_cb = std::move(cb);
        if(!m_on_dialed_cb)
            return m_inner.on_dialed(nullptr);
        m_inner.on_dialed([this](std::unique_ptr<inner_channel_type> ch, const endpoint &ep) { m_on_dialed_cb(std::make_unique<channel_type>(std::move(ch)), ep); });
    }

    void on_dial_failed(plexus::detail::move_only_function<void(const endpoint &, io_error)> cb)
    {
        m_inner.on_dial_failed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(io_error)> cb)
    {
        m_inner.on_error(std::move(cb));
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_inner.on_closed(std::move(cb));
    }

    listen_result listen(const endpoint &ep)
    {
        return m_inner.listen(ep);
    }

    void dial(const endpoint &ep)
    {
        m_inner.dial(ep);
    }

    void cancel_dial(const endpoint &ep)
    {
        m_inner.cancel_dial(ep);
    }

    void close()
    {
        m_inner.close();
    }

    void set_accept_config(const accept_config &cfg)
    {
        m_inner.set_accept_config(cfg);
    }

    // The node probes for set_dial_timeout and set_handshake_timeout and silently skips a transport without one, so a
    // decorator that dropped either forward would drop that node timeout.
    void set_dial_timeout(std::chrono::nanoseconds timeout) noexcept
        requires requires(InnerTransport &t, std::chrono::nanoseconds d) { t.set_dial_timeout(d); }
    {
        m_inner.set_dial_timeout(timeout);
    }

    void set_handshake_timeout(std::chrono::nanoseconds timeout) noexcept
        requires requires(InnerTransport &t, std::chrono::nanoseconds d) { t.set_handshake_timeout(d); }
    {
        m_inner.set_handshake_timeout(timeout);
    }

    std::uint16_t port() const
        requires requires(const InnerTransport &t) { t.port(); }
    {
        return m_inner.port();
    }

private:
    InnerTransport &m_inner;
    plexus::detail::move_only_function<void(std::unique_ptr<channel_type>)> m_on_accepted_cb;
    plexus::detail::move_only_function<void(std::unique_ptr<channel_type>, const endpoint &)> m_on_dialed_cb;
};

}

#endif
