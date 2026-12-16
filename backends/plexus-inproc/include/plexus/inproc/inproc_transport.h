#ifndef HPP_GUARD_PLEXUS_INPROC_INPROC_TRANSPORT_H
#define HPP_GUARD_PLEXUS_INPROC_INPROC_TRANSPORT_H

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/transport_backend.h"

#include "plexus/io/detail/retiring_table.h"

#include "plexus/detail/compat.h"

#include <array>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::inproc {

// The inproc connector: a bus-mediated rendezvous giving listen/dial the same shape asio's acceptor
// has, so the generic engine drives either backend uniformly. A dial to an unregistered endpoint
// fires on_dial_failed with connection_refused — symmetric with a refused TCP connect. The executor
// and bus are held by reference; the caller owns the minted channels (peer_session borrows
// channel&).
template<typename Clock = std::chrono::steady_clock>
class inproc_transport
{
public:
    inproc_transport(inproc_executor<Clock> &exec, inproc_bus<Clock> &bus)
            : m_exec(exec)
            , m_bus(bus)
            , m_retiring()
            , m_listen_ids()
    {
    }

    inproc_transport(const inproc_transport &)            = delete;
    inproc_transport &operator=(const inproc_transport &) = delete;

    ~inproc_transport()
    {
        close();
    }

    static constexpr std::array<std::string_view, 1> mux_schemes{"inproc"};

    void on_accepted(detail::move_only_function<void(std::unique_ptr<inproc_channel<Clock>>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }

    void on_dialed(detail::move_only_function<void(std::unique_ptr<inproc_channel<Clock>>, const io::endpoint &)> cb)
    {
        m_on_dialed_cb = std::move(cb);
    }

    void on_dial_failed(detail::move_only_function<void(const io::endpoint &, io::io_error)> cb)
    {
        m_on_dial_failed_cb = std::move(cb);
    }

    void on_error(detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    void listen(const io::endpoint &ep)
    {
        const std::uint64_t id = m_bus.register_listener(ep, [this](std::unique_ptr<inproc_channel<Clock>> ch) { m_retiring.deliver_or_retire(m_on_accepted_cb, std::move(ch)); });
        if(id == 0)
            return report_error(io::io_error::address_in_use);
        m_listen_ids.push_back(id);
    }

    void dial(const io::endpoint &ep)
    {
        std::unique_ptr<inproc_channel<Clock>> dialer;
        if(!m_bus.accept(ep, [this, &dialer](auto &on_accepted) { dialer = this->connect_pair(on_accepted); }))
            return report_dial_fail(ep, io::io_error::connection_refused);
        m_retiring.deliver_or_retire(m_on_dialed_cb, std::move(dialer), ep);
    }

    void close()
    {
        for(const std::uint64_t id : m_listen_ids)
            m_bus.deregister_listener(id);
        m_listen_ids.clear();
    }

    std::size_t retiring_size() const noexcept
    {
        return m_retiring.size();
    }

private:
    inproc_executor<Clock> &m_exec;
    inproc_bus<Clock> &m_bus;
    io::detail::retiring_table<inproc_channel<Clock>> m_retiring;
    std::vector<std::uint64_t> m_listen_ids;
    detail::move_only_function<void(std::unique_ptr<inproc_channel<Clock>>)> m_on_accepted_cb;
    detail::move_only_function<void(std::unique_ptr<inproc_channel<Clock>>, const io::endpoint &)> m_on_dialed_cb;
    detail::move_only_function<void(const io::endpoint &, io::io_error)> m_on_dial_failed_cb;
    detail::move_only_function<void(io::io_error)> m_on_error_cb;

    template<typename Sink>
    std::unique_ptr<inproc_channel<Clock>> connect_pair(Sink &on_accepted)
    {
        auto dialer   = std::make_unique<inproc_channel<Clock>>(m_exec);
        auto accepted = std::make_unique<inproc_channel<Clock>>(m_exec);
        dialer->connect_to(accepted->local_endpoint());
        accepted->connect_to(dialer->local_endpoint());
        m_retiring.deliver_or_retire(on_accepted, std::move(accepted));
        return dialer;
    }

    void report_dial_fail(const io::endpoint &ep, io::io_error e)
    {
        if(m_on_dial_failed_cb)
            m_on_dial_failed_cb(ep, e);
    }

    void report_error(io::io_error e)
    {
        if(m_on_error_cb)
            m_on_error_cb(e);
    }
};

}

static_assert(plexus::io::transport_backend<plexus::inproc::inproc_transport<>, plexus::inproc::inproc_policy>,
              "inproc_transport must satisfy transport_backend — check the listen/dial/on_* surface");

#endif
