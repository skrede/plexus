#ifndef HPP_GUARD_PLEXUS_INPROC_INPROC_TRANSPORT_H
#define HPP_GUARD_PLEXUS_INPROC_INPROC_TRANSPORT_H

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/retiring_table.h"
#include "plexus/io/detail/transport_sinks.h"

#include "plexus/discovery/contact_card.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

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
// channel&). Each dial is one posted closure that connects the pair, so no channel is delivered on
// dial()'s stack and a dial canceled or closed before it runs connects nothing; a transport with a
// queued closure must not be destroyed before its close has settled.
template<typename Clock = std::chrono::steady_clock>
class inproc_transport : protected io::detail::transport_sinks<inproc_channel<Clock>>
{
    using sinks_type = io::detail::transport_sinks<inproc_channel<Clock>>;

    struct pending_dial
    {
        std::uint64_t id;
        io::endpoint target;
        io::dial_token token;
    };

public:
    inproc_transport(inproc_executor<Clock> &exec, inproc_bus<Clock> &bus)
            : sinks_type([&exec](detail::move_only_function<void()> fn) { exec.post(std::move(fn)); })
            , m_bus(bus)
            , m_next_dial(1)
            , m_ops()
            , m_exec(exec)
            , m_pending()
            , m_listen_ids()
            , m_retiring()
    {
        m_ops.on_settled([this] { this->notify_closed(); });
    }

    inproc_transport(const inproc_transport &)            = delete;
    inproc_transport &operator=(const inproc_transport &) = delete;

    ~inproc_transport()
    {
        withdraw_listeners();
    }

    static constexpr std::array<std::string_view, 1> mux_schemes{"inproc"};

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    io::listen_result listen(const io::endpoint &ep)
    {
        const std::uint64_t id = m_bus.register_listener(ep, [this](std::unique_ptr<inproc_channel<Clock>> ch) { m_retiring.deliver_or_retire(this->accepted_sink(), std::move(ch)); });
        if(id == 0)
            return detail::unexpected(io::io_error::address_in_use);
        m_listen_ids.push_back(id);
        return io::bound_endpoint{ep, port_in_name(ep.address), false};
    }

    void dial(const io::endpoint &ep, io::dial_token token = {})
    {
        m_pending.push_back(pending_dial{m_next_dial++, ep, token});
        post_counted([this, dialed = m_pending.back()] { complete_dial(dialed); });
    }

    void cancel_dial(const io::endpoint &ep, io::dial_token token = {})
    {
        settle_pending([&ep, token](const pending_dial &d) { return d.target == ep && d.token == token; });
    }

    void close()
    {
        withdraw_listeners();
        settle_pending([](const pending_dial &) { return true; });
        m_ops.close();
    }

    void set_accept_config(const io::accept_config &)
    {
    }

    std::size_t retiring_size() const noexcept
    {
        return m_retiring.size();
    }

private:
    inproc_bus<Clock> &m_bus;
    std::uint64_t m_next_dial;
    io::detail::pending_ops m_ops;
    inproc_executor<Clock> &m_exec;
    std::vector<pending_dial> m_pending;
    std::vector<std::uint64_t> m_listen_ids;
    io::detail::retiring_table<inproc_channel<Clock>> m_retiring;

    // The bus rendezvous is on the whole name, so a name spelled host:port is reachable only with its port advertised.
    static std::uint16_t port_in_name(std::string_view name)
    {
        const auto colon = name.rfind(':');
        return colon == std::string_view::npos ? std::uint16_t{0} : discovery::detail::parse_port(name.substr(colon + 1)).value_or(0);
    }

    // The count ends before the work runs, because a sink the work reaches may destroy the transport.
    void post_counted(detail::move_only_function<void()> work)
    {
        m_ops.begin();
        this->post(
                [this, work = std::move(work)]() mutable
                {
                    m_ops.end();
                    work();
                });
    }

    void complete_dial(const pending_dial &dialed)
    {
        if(std::erase_if(m_pending, [&dialed](const pending_dial &d) { return d.id == dialed.id; }) == 0)
            return;
        std::unique_ptr<inproc_channel<Clock>> dialer;
        if(!m_bus.accept(dialed.target, [this, &dialer](auto &on_accepted) { dialer = this->connect_pair(on_accepted); }))
            return this->report_dial_failed(dialed.target, io::io_error::connection_refused, dialed.token);
        m_retiring.deliver_or_retire(this->dialed_sink(), std::move(dialer), dialed.target, dialed.token);
    }

    template<typename Match>
    void settle_pending(Match match)
    {
        for(auto it = m_pending.begin(); it != m_pending.end();)
        {
            if(!match(*it))
            {
                ++it;
                continue;
            }
            post_counted([this, d = std::move(*it)] { this->report_dial_failed(d.target, io::io_error::operation_aborted, d.token); });
            it = m_pending.erase(it);
        }
    }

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

    void withdraw_listeners() noexcept
    {
        for(const std::uint64_t id : m_listen_ids)
            m_bus.deregister_listener(id);
        m_listen_ids.clear();
    }
};

}

static_assert(plexus::io::transport_backend<plexus::inproc::inproc_transport<>, plexus::inproc::inproc_policy>,
              "inproc_transport must satisfy transport_backend; check the listen/dial/on_* surface");

#endif
