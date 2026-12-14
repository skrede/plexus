#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_AWARENESS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_AWARENESS_H

#include "plexus/io/detail/relay_role.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/route_table.h"
#include "plexus/io/detail/report_intake.h"
#include "plexus/io/detail/forward_intake.h"
#include "plexus/io/detail/forward_splice.h"
#include "plexus/io/detail/null_relay_role.h"
#include "plexus/io/detail/forward_sequencer.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/locality.h"
#include "plexus/io/known_peers.h"
#include "plexus/io/route_options.h"
#include "plexus/io/report_options.h"
#include "plexus/io/forward_options.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/reliability_requirement.h"
#include "plexus/io/null_peer_report_emitter.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "plexus/graph/graph_change.h"
#include "plexus/graph/topic_record.h"

#include "plexus/wire/peer_report.h"

#include <cstdint>
#include <optional>
#include <string_view>
#include <type_traits>

namespace plexus::io::detail {

template<typename Policy, typename Clock, typename PeerStorage, typename TopicStorage, typename Registry, typename Observation, typename Emitter, typename Splice>
class peer_awareness
{
public:
    using routes_type = route_table<PeerStorage, TopicStorage>;
    using intake_type = io::detail::report_intake<Clock, routes_type, typename Registry::directory_type, typename Observation::graph_hub_type>;
    using relay_type  = std::conditional_t<std::is_same_v<Emitter, null_peer_report_emitter> && std::is_same_v<Splice, null_forward_splice>, null_relay_role,
                                           relay_role<Policy, Registry, routes_type, Emitter, Splice>>;

    template<typename Engine, typename Sessions>
    peer_awareness(Engine &engine, io::route_options routes, const report_options &report, const forward_options &forward, message_forwarder<Policy> &messages, Sessions &sessions,
                   Observation &observation, const pending_ops &ops)
            : m_route_options(routes)
            , m_report(make_report_ctx(report))
            , m_self(sessions.build().fsm_cfg.self_id)
            , m_routes(m_report)
            , m_intake(messages.intake())
            , m_observation(observation)
            , m_sequencer(engine, sessions.build())
            , m_report_intake(m_routes, messages, sessions.directory(), observation.graph(), m_report, m_route_options, m_self)
            , m_relay(messages, sessions.registry(), m_routes, m_report, ops, m_self, make_forward_ctx(forward))
    {
        m_intake.set_options(forward);
        m_intake.set_consume(routes.usage != route_usage::never);
    }

    peer_awareness(const peer_awareness &)            = delete;
    peer_awareness &operator=(const peer_awareness &) = delete;

    void note_peer(const node_id &id, const endpoint &ep, std::uint64_t now)
    {
        const bool changed = m_routes.peers().note_peer(id, ep, now);
        // A refused card leaves no arbiter row: the table's expiry never sees it, so nothing would clear it.
        if(m_routes.peers().contains(id))
            m_observation.arbiter().note_awareness(id, now);
        m_observation.graph().bump(changed, id, graph::change_kind::appeared);
    }

    // A goodbye withdraws the suggestion a reach gates on, so a reconnect the peer's teardown armed is canceled rather
    // than left to resurrect it. An established session ends on its own teardown; one awaiting its redial ends here.
    void forget(const node_id &id, Registry &registry)
    {
        m_routes.release_all_reporter_load(id);
        const bool changed = m_routes.peers().forget(id);
        registry.deny_redial(id);
        m_intake.dedup().reset_origin(id);
        m_relay.withdraw(id);
        m_relay.clear_decline(id);
        m_routes.forget_reported(id);
        m_observation.graph().bump(changed, id, graph::change_kind::disappeared);
        // After the bump, so observers see the disappearance before the lost edge, as an expiry orders them.
        m_observation.arbiter().withdraw_awareness(id, aging_now<Clock>());
    }

    // Under the identity the handshake asserts, so every count, enumeration and by-participant view, a polytype
    // disagreement included, answers for the whole graph. No wire verb rides this: peers learn it from declare/subscribe.
    void note_local_topic(std::string_view fqn, std::string_view type_name, std::optional<std::uint64_t> type_id, graph::topic_role role)
    {
        const bool changed = m_routes.topics().upsert(graph::topic_edge{m_self, fqn, type_name, type_id, role}).changed;
        m_observation.graph().bump(changed, m_self, graph::change_kind::appeared);
    }

    void forget_local_topic(std::string_view fqn, graph::topic_role role)
    {
        const bool changed = m_routes.topics().remove_edge(m_self, fqn, role);
        m_observation.graph().bump(changed, m_self, graph::change_kind::disappeared);
    }

    void ingest_report(const node_id &reporter, const wire::peer_report &pr)
    {
        m_report_intake.ingest(m_self, reporter, pr);
    }

    bool admits(const node_id &id, locality reach_mask, reliability_requirement require) const
    {
        if(reach_mask == locality::any && require == reliability_requirement::any)
            return true;
        auto ep = m_routes.peers().lookup(id);
        if(!ep)
            return false;
        if(reach_mask != locality::any && !any_set(reach_mask, tier_of(ep->scheme)))
            return false;
        return require == reliability_requirement::any || scheme_is_reliable(ep->scheme);
    }

    void set_usage(route_usage usage)
    {
        m_route_options.usage = usage;
        m_intake.set_consume(usage != route_usage::never);
    }

    io::route_options route_options() const noexcept
    {
        return m_route_options;
    }

    routes_type &routes() noexcept
    {
        return m_routes;
    }

    const routes_type &routes() const noexcept
    {
        return m_routes;
    }

    intake_type &report_intake() noexcept
    {
        return m_report_intake;
    }

    relay_type &relay() noexcept
    {
        return m_relay;
    }

    const relay_type &relay() const noexcept
    {
        return m_relay;
    }

    const forward_sequencer &sequencer() const noexcept
    {
        return m_sequencer;
    }

private:
    io::route_options m_route_options;
    report_universe_ctx m_report;
    const node_id &m_self;
    routes_type m_routes;
    forward_intake &m_intake;
    Observation &m_observation;
    forward_sequencer m_sequencer;
    intake_type m_report_intake;
    PLEXUS_NO_UNIQUE_ADDRESS relay_type m_relay;
};

}

#endif
