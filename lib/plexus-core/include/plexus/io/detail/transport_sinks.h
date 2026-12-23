#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_TRANSPORT_SINKS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_TRANSPORT_SINKS_H

#include "plexus/io/detail/close_notification.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/transport_backend.h"

#include "plexus/detail/compat.h"

#include <memory>
#include <utility>

namespace plexus::io::detail {

// A transport's completion sinks. notify_closed() settles the transport: the on_closed handler it holds is posted once
// through the transport's post function, and so is each one installed after that, so every later owner hears of the close.
template<typename Channel>
class transport_sinks
{
public:
    explicit transport_sinks(io::post_fn post)
            : m_settled(false)
            , m_post(std::move(post))
            , m_closed()
            , m_on_error_cb()
            , m_on_accepted_cb()
            , m_on_dial_failed_cb()
            , m_on_dialed_cb()
    {
    }

    transport_sinks(const transport_sinks &)            = delete;
    transport_sinks &operator=(const transport_sinks &) = delete;

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<Channel>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }

    void on_dialed(plexus::detail::move_only_function<void(std::unique_ptr<Channel>, const io::endpoint &)> cb)
    {
        m_on_dialed_cb = std::move(cb);
    }

    void on_dial_failed(plexus::detail::move_only_function<void(const io::endpoint &, io_error)> cb)
    {
        m_on_dial_failed_cb = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        if(m_settled && cb)
            return m_post(std::move(cb));
        m_closed.install(std::move(cb));
    }

protected:
    plexus::detail::move_only_function<void(std::unique_ptr<Channel>)> &accepted_sink() noexcept
    {
        return m_on_accepted_cb;
    }

    plexus::detail::move_only_function<void(std::unique_ptr<Channel>, const io::endpoint &)> &dialed_sink() noexcept
    {
        return m_on_dialed_cb;
    }

    void report_dial_failed(const io::endpoint &ep, io_error e)
    {
        if(m_on_dial_failed_cb)
            m_on_dial_failed_cb(ep, e);
    }

    void report_error(io_error e)
    {
        if(m_on_error_cb)
            m_on_error_cb(e);
    }

    void notify_closed()
    {
        m_settled = true;
        m_closed.notify(m_post);
    }

    void post(plexus::detail::move_only_function<void()> fn)
    {
        m_post(std::move(fn));
    }

private:
    bool m_settled;
    io::post_fn m_post;
    close_notification m_closed;
    plexus::detail::move_only_function<void(io_error)> m_on_error_cb;
    plexus::detail::move_only_function<void(std::unique_ptr<Channel>)> m_on_accepted_cb;
    plexus::detail::move_only_function<void(const io::endpoint &, io_error)> m_on_dial_failed_cb;
    plexus::detail::move_only_function<void(std::unique_ptr<Channel>, const io::endpoint &)> m_on_dialed_cb;
};

}

#endif
