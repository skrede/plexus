#ifndef HPP_GUARD_PLEXUS_FREERTOS_DETAIL_LWIP_DIALER_H
#define HPP_GUARD_PLEXUS_FREERTOS_DETAIL_LWIP_DIALER_H

#include "plexus/freertos/detail/lwip_errors.h"

#include "plexus/freertos/freertos_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"

#include "plexus/stream/stream_socket.h"

#include "plexus/detail/compat.h"

#include <array>
#include <cstddef>
#include <utility>
#include <optional>
#include <system_error>

namespace plexus::freertos::detail {

template<plexus::stream::stream_socket Socket, std::size_t N>
class lwip_dialer
{
    struct pending
    {
        Socket socket;
        plexus::io::endpoint ep;
        plexus::io::dial_token token;
    };

public:
    using failed_cb = plexus::detail::move_only_function<void(const plexus::io::endpoint &, plexus::io::io_error, plexus::io::dial_token)>;

    explicit lwip_dialer(freertos_executor &ex)
            : m_executor(ex)
            , m_pending()
            , m_count(0)
            , m_on_failed_cb()
    {
    }

    void on_failed(failed_cb cb)
    {
        m_on_failed_cb = std::move(cb);
    }

    void report(const plexus::io::endpoint &ep, plexus::io::io_error e, plexus::io::dial_token token)
    {
        if(m_on_failed_cb)
            m_on_failed_cb(ep, e, token);
    }

    // The owner closes the transport and drains the executor before destroying it, as for the asio transports.
    void refuse(const plexus::io::endpoint &ep, plexus::io::io_error e, plexus::io::dial_token token)
    {
        m_executor.post([this, ep, e, token] { report(ep, e, token); });
    }

    void dial(const plexus::io::endpoint &ep, plexus::io::dial_token token)
    {
        if(m_count == N)
            return refuse(ep, plexus::io::io_error::would_block, token);
        Socket socket;
        if(std::error_code ec = socket.connect(ep); ec)
            return refuse(ep, map_error(ec), token);
        m_pending[m_count++] = pending{std::move(socket), ep, token};
    }

    // An entry leaves the table before its callback runs, so a callback may dial again.
    template<typename Connected>
    void complete_each(Connected &&on_connected)
    {
        for(std::size_t i = 0; i < m_count;)
        {
            const std::optional<std::error_code> outcome = m_pending[i].socket.connect_outcome();
            if(!outcome)
            {
                ++i;
                continue;
            }
            pending done = take(i);
            if(*outcome)
                report(done.ep, map_error(*outcome), done.token);
            else
                on_connected(std::move(done.socket), done.ep, done.token);
        }
    }

    void cancel(const plexus::io::endpoint &ep, plexus::io::dial_token token)
    {
        for(std::size_t i = 0; i < m_count;)
        {
            if(m_pending[i].ep != ep || m_pending[i].token != token)
            {
                ++i;
                continue;
            }
            pending canceled = take(i);
            canceled.socket.close();
            refuse(canceled.ep, plexus::io::io_error::operation_aborted, canceled.token);
        }
    }

    void abort_all()
    {
        for(std::size_t i = 0; i < m_count; ++i)
        {
            m_pending[i].socket.close();
            refuse(m_pending[i].ep, plexus::io::io_error::operation_aborted, m_pending[i].token);
        }
        m_count = 0;
    }

private:
    freertos_executor &m_executor;
    std::array<pending, N> m_pending;
    std::size_t m_count;
    failed_cb m_on_failed_cb;

    pending take(std::size_t i)
    {
        pending done = std::move(m_pending[i]);
        if(i != --m_count)
            m_pending[i] = std::move(m_pending[m_count]);
        return done;
    }
};

}

#endif
