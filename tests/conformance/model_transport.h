#ifndef HPP_GUARD_TESTS_CONFORMANCE_MODEL_TRANSPORT_H
#define HPP_GUARD_TESTS_CONFORMANCE_MODEL_TRANSPORT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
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
#include <optional>
#include <algorithm>
#include <string_view>

namespace conformance_model {

using model_bus      = plexus::inproc::inproc_bus<plexus::testing::test_clock>;
using model_channel  = plexus::inproc::inproc_channel<plexus::testing::test_clock>;
using model_executor = plexus::inproc::inproc_executor<plexus::testing::test_clock>;

enum class model_flaw : std::uint8_t
{
    none,
    completes_dial_inline,
    settles_dial_twice,
    ignores_cancel,
    accepts_unserved_scheme,
    reports_listen_failure_as_error,
    closes_transport_early,
    cancels_sibling_dials,
    drops_dial_token
};

constexpr std::string_view model_name(model_flaw flaw) noexcept
{
    switch(flaw)
    {
        case model_flaw::none:
            return "conforming model";
        case model_flaw::completes_dial_inline:
            return "model completing a dial inside dial()";
        case model_flaw::settles_dial_twice:
            return "model reporting a refused dial twice";
        case model_flaw::ignores_cancel:
            return "model ignoring cancel_dial";
        case model_flaw::accepts_unserved_scheme:
            return "model serving a scheme it does not serve";
        case model_flaw::reports_listen_failure_as_error:
            return "model raising on_error for a failed listen";
        case model_flaw::closes_transport_early:
            return "model settling close() before its last event";
        case model_flaw::cancels_sibling_dials:
            return "model canceling every dial to an endpoint";
        case model_flaw::drops_dial_token:
            return "model reporting a dial without its token";
    }
    return "model";
}

inline constexpr std::string_view model_scheme = "model";
inline constexpr std::string_view held_address = "held";

// The listener and the dialer share the bus's endpoint table. A dial to the held address stays pending until it is
// canceled or the transport closes. Every completion is posted, and each flaw breaks exactly one rule of the contract.
template<model_flaw Flaw>
class model_transport : public plexus::io::detail::transport_sinks<model_channel>
{
    struct held_dial
    {
        plexus::io::endpoint target;
        plexus::io::dial_token token;

        bool operator==(const held_dial &) const = default;
    };

public:
    model_transport(model_executor &ex, model_bus &bus)
            : transport_sinks([&ex](plexus::detail::move_only_function<void()> fn) { ex.post(std::move(fn)); })
            , m_bus(bus)
            , m_ex(ex)
            , m_listen_ids()
            , m_held()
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
        if(const std::optional<plexus::io::io_error> e = unusable(ep))
            return fail_listen(*e);
        const std::uint64_t id = m_bus.register_listener(ep, [this](std::unique_ptr<model_channel> ch) { post_accepted(std::move(ch)); });
        if(id == 0)
            return fail_listen(plexus::io::io_error::address_in_use);
        m_listen_ids.push_back(id);
        return plexus::io::bound_endpoint{ep, 0, false};
    }

    void dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        if(const std::optional<plexus::io::io_error> e = unusable(ep))
            return post([this, ep, token, e = *e] { fail_dial(ep, e, token); });
        if(ep.address == held_address)
        {
            m_held.push_back(held_dial{ep, token});
            return;
        }
        std::unique_ptr<model_channel> dialer;
        if(!m_bus.accept(ep, [this, &dialer](auto &on_accepted) { dialer = this->connect_pair(on_accepted); }))
            return refuse(ep, token);
        post([this, ep, token, ch = std::move(dialer)]() mutable { m_retiring.deliver_or_retire(dialed_sink(), std::move(ch), ep, reported(token)); });
    }

    void cancel_dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        const auto canceled = [&ep, token](const held_dial &held) { return names(held, ep, token); };
        for(const held_dial &held : m_held)
            if(canceled(held))
                abort(held);
        std::erase_if(m_held, canceled);
    }

    void close()
    {
        if constexpr(Flaw == model_flaw::closes_transport_early)
            notify_closed();
        for(const held_dial &held : std::exchange(m_held, {}))
            abort(held);
        withdraw_listeners();
        if constexpr(Flaw != model_flaw::closes_transport_early)
            notify_closed();
    }

    void set_accept_config(const plexus::io::accept_config &)
    {
    }

private:
    model_bus &m_bus;
    model_executor &m_ex;
    std::vector<std::uint64_t> m_listen_ids;
    std::vector<held_dial> m_held;
    plexus::io::detail::retiring_table<model_channel> m_retiring;

    static bool names(const held_dial &held, const plexus::io::endpoint &ep, plexus::io::dial_token token)
    {
        if(Flaw == model_flaw::ignores_cancel)
            return false;
        return held.target == ep && (Flaw == model_flaw::cancels_sibling_dials || held.token == token);
    }

    static plexus::io::dial_token reported(plexus::io::dial_token token) noexcept
    {
        return Flaw == model_flaw::drops_dial_token ? plexus::io::dial_token{} : token;
    }

    void fail_dial(const plexus::io::endpoint &ep, plexus::io::io_error e, plexus::io::dial_token token)
    {
        report_dial_failed(ep, e, reported(token));
    }

    void abort(const held_dial &held)
    {
        post([this, held] { fail_dial(held.target, plexus::io::io_error::operation_aborted, held.token); });
    }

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

    std::optional<plexus::io::io_error> unusable(const plexus::io::endpoint &ep) const
    {
        if(Flaw != model_flaw::accepts_unserved_scheme && ep.scheme != model_scheme)
            return plexus::io::io_error::unsupported;
        if(ep.address.empty())
            return plexus::io::io_error::invalid_endpoint;
        return std::nullopt;
    }

    plexus::io::listen_result fail_listen(plexus::io::io_error e)
    {
        if constexpr(Flaw == model_flaw::reports_listen_failure_as_error)
            post([this, e] { report_error(e); });
        return plexus::detail::unexpected(e);
    }

    void refuse(const plexus::io::endpoint &ep, plexus::io::dial_token token)
    {
        if constexpr(Flaw == model_flaw::completes_dial_inline)
            fail_dial(ep, plexus::io::io_error::connection_refused, token);
        else
            post([this, ep, token] { fail_dial(ep, plexus::io::io_error::connection_refused, token); });
        if constexpr(Flaw == model_flaw::settles_dial_twice)
            post([this, ep, token] { fail_dial(ep, plexus::io::io_error::connection_refused, token); });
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
