#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_RPC_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_RPC_H

#include "plexus/detail/fail_closed.h"
#include "plexus/detail/call_origination.h"

#include "plexus/node_id.h"
#include "plexus/publisher_gid.h"

#include "plexus/io/endpoint_seam.h"
#include "plexus/io/route_options.h"

#include <span>
#include <chrono>
#include <string>
#include <vector>
#include <cstddef>
#include <utility>
#include <optional>
#include <algorithm>
#include <string_view>

namespace plexus::detail {

template<typename Policy, typename Engine>
class node_rpc
{
public:
    node_rpc(Engine &engine, typename Policy::executor_type executor, const plexus::node_id &id)
            : m_engine(engine)
            , m_id(id)
            , m_served_fqns()
            , m_executor(executor)
    {
    }

    node_rpc(const node_rpc &)            = delete;
    node_rpc &operator=(const node_rpc &) = delete;

    // Routes to the first demand target with a complete session and issues the plain direct call. The
    // consumer has no served-fqn signal to pre-decide direct-vs-forward, so resolution is
    // EX-POST: only when that direct answer is rpc_status::no_handler does the wrapper resolve a
    // reported via-relay origin and re-issue the request ONCE as a forwarded call. With NO connected
    // provider the completion is POSTED with an absent status (the out-of-band no_provider verdict,
    // never a fabricated rpc_status) — it never hangs, buffers, or queues. A pure-direct node (no
    // non-direct candidate) installs the byte-identical thin adapter and pays none of the fallback work.
    template<typename Targets, typename OnReply>
    void call(const Targets &targets, std::string_view fqn, std::span<const std::byte> param, OnReply on_reply, std::optional<std::chrono::nanoseconds> deadline)
    {
        const bool with_fallback = m_engine.awareness().route_options().usage != io::route_usage::never && detail::first_via_relay_origin(m_engine, m_id).has_value();
        std::optional<plexus::node_id> target;
        targets.for_each_demand_target(
                [&](const plexus::node_id &peer)
                {
                    const auto *session = m_engine.sessions().directory().session_for(peer);
                    if(!target && session != nullptr && session->status().is_complete())
                        target = peer;
                });
        if(target)
        {
            const std::optional<publisher_gid> provider{publisher_gid{*target, 0}};
            detail::issue_direct_call(m_engine, m_id, *m_engine.sessions().directory().session_for(*target), fqn, param, std::move(on_reply), provider, deadline, with_fallback);
            return;
        }
        Policy::post(m_executor, [on_reply = std::move(on_reply)]() mutable { on_reply(std::nullopt, {}, std::nullopt); });
    }

    // The served-FQN set is checked BEFORE the forwarder is touched, so a refused (duplicate-local)
    // registration throws with ZERO side effects, closing the forwarder's silent-overwrite hijack.
    void serve(std::string_view fqn, io::handler_fn handler)
    {
        if(std::find(m_served_fqns.begin(), m_served_fqns.end(), fqn) != m_served_fqns.end())
            plexus::detail::fail_closed("plexus: a procedure is already served locally on this fqn");
        m_served_fqns.emplace_back(fqn);
        m_engine.procedures().serve(fqn, std::move(handler));
    }

    void retire(std::string_view fqn)
    {
        m_engine.procedures().retire(fqn);
        std::erase(m_served_fqns, std::string{fqn});
    }

private:
    Engine &m_engine;
    const plexus::node_id &m_id;
    std::vector<std::string> m_served_fqns;
    typename Policy::executor_type m_executor;
};

}

#endif
