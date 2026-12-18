#ifndef HPP_GUARD_TESTS_CONFORMANCE_MODEL_TRANSPORT_H
#define HPP_GUARD_TESTS_CONFORMANCE_MODEL_TRANSPORT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"

#include "plexus/io/detail/retiring_table.h"
#include "plexus/io/detail/transport_sinks.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/testing/test_clock.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <memory>
#include <vector>
#include <cstdint>
#include <utility>
#include <string_view>

namespace conformance_model {

using model_bus      = plexus::inproc::inproc_bus<plexus::testing::test_clock>;
using model_channel  = plexus::inproc::inproc_channel<plexus::testing::test_clock>;
using model_executor = plexus::inproc::inproc_executor<plexus::testing::test_clock>;

enum class model_flaw : std::uint8_t
{
    none,
    completes_dial_inline
};

constexpr std::string_view model_name(model_flaw flaw) noexcept
{
    switch(flaw)
    {
        case model_flaw::none:
            return "conforming model";
        case model_flaw::completes_dial_inline:
            return "model completing a dial inside dial()";
    }
    return "model";
}

// The listener and the dialer share the bus's endpoint table. Every completion is posted, except the one the flaw
// under test runs on the caller's stack.
template<model_flaw Flaw>
class model_transport : public plexus::io::detail::transport_sinks<model_channel>
{
public:
    model_transport(model_executor &ex, model_bus &bus)
            : transport_sinks([&ex](plexus::detail::move_only_function<void()> fn) { ex.post(std::move(fn)); })
            , m_bus(bus)
            , m_ex(ex)
            , m_listen_ids()
            , m_retiring()
    {
    }

    model_transport(const model_transport &)            = delete;
    model_transport &operator=(const model_transport &) = delete;

    ~model_transport()
    {
        withdraw_listeners();
    }

    plexus::io::listen_result listen(const plexus::io::endpoint &ep)
    {
        const std::uint64_t id = m_bus.register_listener(ep, [this](std::unique_ptr<model_channel> ch) { post_accepted(std::move(ch)); });
        if(id == 0)
            return plexus::detail::unexpected(plexus::io::io_error::address_in_use);
        m_listen_ids.push_back(id);
        return plexus::io::bound_endpoint{ep, 0, false};
    }

    void dial(const plexus::io::endpoint &ep)
    {
        std::unique_ptr<model_channel> dialer;
        if(!m_bus.accept(ep, [this, &dialer](auto &on_accepted) { dialer = this->connect_pair(on_accepted); }))
            return refuse(ep);
        post([this, ep, ch = std::move(dialer)]() mutable { m_retiring.deliver_or_retire(dialed_sink(), std::move(ch), ep); });
    }

    void cancel_dial(const plexus::io::endpoint &)
    {
    }

    void close()
    {
        withdraw_listeners();
        notify_closed();
    }

    void set_accept_config(const plexus::io::accept_config &)
    {
    }

private:
    model_bus &m_bus;
    model_executor &m_ex;
    std::vector<std::uint64_t> m_listen_ids;
    plexus::io::detail::retiring_table<model_channel> m_retiring;

    template<typename Sink>
    std::unique_ptr<model_channel> connect_pair(Sink &on_accepted)
    {
        auto dialer   = std::make_unique<model_channel>(m_ex);
        auto accepted = std::make_unique<model_channel>(m_ex);
        dialer->connect_to(accepted->local_endpoint());
        accepted->connect_to(dialer->local_endpoint());
        on_accepted(std::move(accepted));
        return dialer;
    }

    void post_accepted(std::unique_ptr<model_channel> ch)
    {
        post([this, ch = std::move(ch)]() mutable { m_retiring.deliver_or_retire(accepted_sink(), std::move(ch)); });
    }

    void refuse(const plexus::io::endpoint &ep)
    {
        if constexpr(Flaw == model_flaw::completes_dial_inline)
            report_dial_failed(ep, plexus::io::io_error::connection_refused);
        else
            post([this, ep] { report_dial_failed(ep, plexus::io::io_error::connection_refused); });
    }

    void withdraw_listeners() noexcept
    {
        for(const std::uint64_t id : m_listen_ids)
            m_bus.deregister_listener(id);
        m_listen_ids.clear();
    }
};

static_assert(plexus::io::transport_verbs<model_transport<model_flaw::none>, model_channel>);

}

#endif
