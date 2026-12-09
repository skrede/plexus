#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_RELAY_SPLICE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_RELAY_SPLICE_H

#include "plexus/io/detail/forward_splice.h"

#include "plexus/io/forward_options.h"
#include "plexus/io/demand_transition.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/wire/frame_reassembler.h"

#include "plexus/node_id.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <type_traits>

namespace plexus::io::detail {

template<typename Policy, typename Registry, typename Routes, typename Splice>
class relay_splice
{
    using session_type = typename Registry::session_type;
    using channel_type = typename Registry::channel_type;

public:
    relay_splice(message_forwarder<Policy> &messages, Registry &registry, const Routes &routes, const forward_ctx &forward)
            : m_splice(forward)
            , m_registry(registry)
            , m_routes(routes)
            , m_messages(messages)
    {
    }

    relay_splice(const relay_splice &)            = delete;
    relay_splice &operator=(const relay_splice &) = delete;

    // Bind the forwarded-receive re-fan seam to the relay twin. A non-relay engine threads the null twin,
    // so the hook is never installed and the forwarded receive stays a pure local delivery — no splice
    // pool, no envelope encode, no forwarding-send code reached.
    template<typename Coordinator>
    void install(Coordinator &coordinator)
    {
        if constexpr(!std::is_same_v<Splice, null_forward_splice>)
        {
            m_messages.on_forward_refan([this](std::uint64_t hash, const node_id &origin, std::uint8_t hop, std::span<const std::byte> inner, const channel_type *arrival,
                                               const wire::shared_bytes *owner) { m_splice.refan(m_messages, hash, origin, hop, inner, arrival, owner); });
            m_messages.on_demand_transition(
                    [this, &coordinator](std::string_view node_name, std::string_view fqn, demand_transition dir, demand_role role)
                    {
                        coordinator.on_edge(node_name, fqn, dir, role);
                        propagate_demand(fqn, dir, role);
                    });
            install_originate();
        }
    }

private:
    Splice m_splice;
    Registry &m_registry;
    const Routes &m_routes;
    message_forwarder<Policy> &m_messages;

    // A downstream consumer subscribed a topic on the relay (an incoming subscribe folds as demand
    // up on the serving side): confine the constrained leg to demanded, in-scope topics by
    // subscribing upstream on the session of every directly-attached origin publishing the fqn. An
    // out-of-scope topic never propagates, so it never transits the narrow leg. The relay's own
    // upstream subscribe folds as demand up on the SUBSCRIBER side and is ignored here.
    void propagate_demand(std::string_view fqn, demand_transition dir, demand_role role)
    {
        if constexpr(!std::is_same_v<Splice, null_forward_splice>)
        {
            if(dir != demand_transition::up || role != demand_role::publisher || !m_splice.forward_scope_admits(fqn))
                return;
            m_registry.for_each_connected(
                    [&](const node_id &, session_type &s)
                    {
                        if(s.is_complete() && m_routes.publishes(s.peer_identity(), fqn))
                            s.subscribe(fqn);
                    });
        }
    }

    // The re-origination gate: forward_scope_admits (the engine matcher, reachable only here) AND
    // self-route-aware non-local demand, then reuse refan -> fan_forwarded_buffer (hop 0 -> out_hop
    // 1, per-relay seq, arrival-excluded) and the receive-edge (origin, arrival-relay) dedup.
    void install_originate()
    {
        m_messages.on_originate(
                [this](std::uint64_t hash, const node_id &origin, std::span<const std::byte> inner, const channel_type *arrival)
                {
                    const std::string_view fqn = m_messages.fqn_for(hash);
                    if(fqn.empty() || !m_splice.forward_scope_admits(fqn) || !m_messages.has_remote_demand(hash, static_cast<const void *>(arrival)))
                        return;
                    m_splice.refan(m_messages, hash, origin, 0, inner, arrival, nullptr);
                });
    }
};

}

#endif
