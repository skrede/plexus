#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_RIG_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_RIG_H

#include "plexus/testing/detail/conformance_probe.h"
#include "plexus/testing/detail/conformance_rules.h"
#include "plexus/testing/detail/conformance_keeper.h"
#include "plexus/testing/detail/conformance_token_rules.h"

#include "plexus/testing/conformance_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/bound_endpoint.h"

#include <vector>
#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::testing::detail {

// One scenario's adapter, log and kept channels. Every verb the rig calls runs inside a verb scope, so an event the
// verb completes on its own stack is recorded with that scope.
template<conformance_adapter A>
class scenario_rig
{
public:
    scenario_rig()
            : m_log()
            , m_adapter()
            , m_found()
            , m_dials()
            , m_keeper(m_log)
    {
        install_sinks(m_adapter.listener(), m_log, m_keeper, listener_source);
        install_sinks(m_adapter.dialer(), m_log, m_keeper, dialer_source);
    }

    scenario_rig(const scenario_rig &)            = delete;
    scenario_rig &operator=(const scenario_rig &) = delete;

    A &adapter() noexcept
    {
        return m_adapter;
    }

    const event_log &log() const noexcept
    {
        return m_log;
    }

    channel_keeper<typename A::channel_type> &channels() noexcept
    {
        return m_keeper;
    }

    io::listen_result listen(const io::endpoint &ep)
    {
        const verb_scope scope(m_log, "listen");
        return m_adapter.listener().listen(ep);
    }

    // Neither half of a token is ever zero, so a transport that loses one of them reports a token no dial was given.
    named_dial dial(const io::endpoint &ep)
    {
        const named_dial dialed{ep, io::dial_token{1, static_cast<std::uint32_t>(m_dials.size() + 1)}};
        m_dials.push_back(dialed);
        const verb_scope scope(m_log, "dial");
        m_adapter.dialer().dial(ep, dialed.token);
        return dialed;
    }

    void cancel_dial(const named_dial &dialed)
    {
        const verb_scope scope(m_log, "cancel_dial");
        m_adapter.dialer().cancel_dial(dialed.endpoint, dialed.token);
    }

    void close_transport(std::int32_t source)
    {
        {
            const verb_scope scope(m_log, "close");
            (source == listener_source ? m_adapter.listener() : m_adapter.dialer()).close();
        }
        await_closed(source);
    }

    void drain()
    {
        detail::drain(m_adapter);
    }

    template<typename Pred>
    void await(Pred done)
    {
        detail::pump_until(m_adapter, done);
        drain();
    }

    void await_settled(const io::endpoint &ep)
    {
        await([this, &ep] { return settlements(m_log, ep) > 0; });
    }

    void await_closed(std::int32_t source)
    {
        await([this, source] { return count_of(m_log, source, event_kind::closed) > 0; });
    }

    named_dial connect(const io::endpoint &ep)
    {
        const named_dial dialed = dial(ep);
        await([this, &ep] { return settlements(m_log, ep) > 0 && (!A::config.delivers_accepts || count_of(m_log, listener_source, event_kind::accepted) > 0); });
        return dialed;
    }

    void check(std::vector<violation> found)
    {
        m_found = gather(std::move(m_found), std::move(found));
    }

    // Closes every kept channel and pumps until each one's own on_closed has destroyed it, so no channel is destroyed
    // with an operation outstanding.
    std::vector<violation> settle()
    {
        m_keeper.close_all();
        await([this] { return m_keeper.empty(); });
        return gather(std::exchange(m_found, {}), check_results_carry_tokens(m_log, m_dials));
    }

private:
    // The log outlives the adapter, whose transports hold sinks that write to it.
    event_log m_log;
    A m_adapter;
    std::vector<violation> m_found;
    std::vector<named_dial> m_dials;
    channel_keeper<typename A::channel_type> m_keeper;
};

}

#endif
