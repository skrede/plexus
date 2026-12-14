#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_AWARENESS_SWEEP_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_AWARENESS_SWEEP_H

#include "plexus/io/detail/forward_intake.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/observer_fanout.h"

#include "plexus/io/known_peers.h"
#include "plexus/io/liveness_event.h"
#include "plexus/io/peer_liveliness.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/liveliness_monitor.h"
#include "plexus/io/liveliness_options.h"
#include "plexus/io/peer_liveliness_event.h"
#include "plexus/io/session_build_context.h"

#include "plexus/graph/graph_change.h"

#include "plexus/detail/compat.h"

#include "plexus/node_id.h"

#include <chrono>
#include <vector>
#include <cstdint>
#include <utility>

namespace plexus::io::detail {

template<typename Policy, typename Clock, typename LivelinessStorage, typename Registry, typename Routes, typename GraphHub, typename Relay>
class awareness_sweep
{
    using arbiter_type = peer_liveliness<typename LivelinessStorage::arbiter>;
    using session_type = typename Registry::session_type;

public:
    using monitor_type = liveliness_monitor<Policy, Clock, typename LivelinessStorage::monitor>;

    // The monitor starts ticking once every hook it drives is in place.
    awareness_sweep(typename Policy::executor_type executor, Registry &registry, Relay &relay, Routes &routes, arbiter_type &peer_liveliness, GraphHub &graph,
                    const liveliness_options &liveliness, session_build_context<Policy> &build, observer_fanout<Policy> &fanout)
            : m_relay(relay)
            , m_routes(routes)
            , m_graph(graph)
            , m_registry(registry)
            , m_intake(build.messages.intake())
            , m_last_emit_ns(0)
            , m_peer_liveliness(peer_liveliness)
            , m_liveliness(liveliness)
            , m_on_liveness_cb()
            , m_monitor(executor)
    {
        build.messages.delivery().set_on_data_stamp([&monitor = m_monitor](const node_id &ep, std::uint64_t topic_hash) { monitor.stamp_data(ep, topic_hash); });
        install_heartbeat_hooks(build, fanout);
        m_monitor.on_tick_action([this] { tick(); });
        m_monitor.start();
    }

    awareness_sweep(const awareness_sweep &)            = delete;
    awareness_sweep &operator=(const awareness_sweep &) = delete;

    void on_liveness(plexus::detail::move_only_function<void(const liveness_event &)> cb)
    {
        m_on_liveness_cb = std::move(cb);
    }

    monitor_type &monitor() noexcept
    {
        return m_monitor;
    }

    // The single per-tick action, not a second timer. The verdicts settle last so a TTL expiry or a stale teardown
    // lands in the same tick's evaluation.
    void tick()
    {
        const std::uint64_t now                = aging_now<Clock>();
        const std::uint64_t interval           = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(m_liveliness.heartbeat_interval).count());
        const std::chrono::nanoseconds timeout = m_liveliness.session_teardown_timeout;
        // A tick whose own heartbeat is overdue by the teardown timeout ran late: the silence it would read is a local stall.
        const bool stalled = now - m_last_emit_ns >= static_cast<std::uint64_t>(timeout.count());
        if(now - m_last_emit_ns >= interval)
        {
            m_registry.for_each_connected([](const node_id &, session_type &s) { s.sender().emit_heartbeat(); });
            m_relay.reassert();
            m_last_emit_ns = now;
        }
        sweep_aged_awareness();
        if(!stalled)
            sweep_stale_sessions(timeout);
        m_peer_liveliness.evaluate(now);
    }

private:
    Relay &m_relay;
    Routes &m_routes;
    GraphHub &m_graph;
    Registry &m_registry;
    forward_intake &m_intake;
    std::uint64_t m_last_emit_ns;
    arbiter_type &m_peer_liveliness;
    liveliness_options m_liveliness;
    plexus::detail::move_only_function<void(const liveness_event &)> m_on_liveness_cb;
    // Last, so its timer and the tick action that reads every member above are destroyed first.
    monitor_type m_monitor;

    // A received heartbeat asserts session presence and refreshes the peer's discovery TTL, so a heartbeating peer never
    // ages out of awareness when its announces lapse; the refresh invents no awareness for a peer that is not known.
    void install_heartbeat_hooks(session_build_context<Policy> &build, observer_fanout<Policy> &fanout)
    {
        build.on_stamp_seen = [&monitor = m_monitor, &routes = m_routes, &arbiter = m_peer_liveliness](const node_id &ep)
        {
            monitor.stamp_seen(ep);
            routes.peers().refresh(ep, aging_now<Clock>());
            arbiter.note_heartbeat(ep, aging_now<Clock>());
        };
        build.on_decline_seen = [&relay = m_relay](const node_id &ep, bool declines) { relay.note_decline(ep, declines); };
        m_monitor.on_liveness([&fanout, &cb = m_on_liveness_cb](const liveness_event &ev) { fanout.post_counted([&cb, ev](auto &) { fan_liveness(cb, ev); }); });
        m_peer_liveliness.on_verdict([&fanout](const peer_liveliness_event &ev) { fanout.post_liveliness(ev); });
    }

    static void fan_liveness(plexus::detail::move_only_function<void(const liveness_event &)> &cb, const liveness_event &ev)
    {
        if(cb)
            cb(ev);
    }

    // Awareness-only removal: a peer that stopped re-announcing and was not refreshed by a heartbeat is forgotten, and a
    // reported origin ages out the same way, its topics retiring with it. The sessions stay, since an active session
    // outlives its awareness entry.
    void sweep_aged_awareness()
    {
        const std::uint64_t now      = aging_now<Clock>();
        const std::uint64_t ttl      = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(m_liveliness.awareness_ttl).count());
        const std::uint64_t deadline = now > ttl ? now - ttl : 0;
        m_routes.peers().expire_older_than(deadline,
                                           [this, now](const node_id &id)
                                           {
                                               m_routes.release_all_reporter_load(id);
                                               m_intake.dedup().reset_origin(id);
                                               m_relay.withdraw(id);
                                               m_routes.forget_reported(id);
                                               m_graph.bump(true, id, graph::change_kind::disappeared);
                                               // After the bump, so observers see the disappearance before the lost edge.
                                               m_peer_liveliness.withdraw_awareness(id, now);
                                           });
    }

    // The keys are gathered first and torn down after the walk, since a teardown fires callbacks that may change the slots.
    void sweep_stale_sessions(std::chrono::nanoseconds timeout)
    {
        if(timeout.count() == 0)
            return;
        std::vector<node_id> stale;
        m_registry.for_each_connected(
                [&](const node_id &id, const session_type &s)
                {
                    if(s.lifecycle(engine_internal_t{}).silent(engine_internal_t{}, timeout))
                        stale.push_back(id);
                });
        for(const node_id &id : stale)
            m_registry.tear_down_stale(id, disconnect_cause::heartbeat_timeout);
    }
};

}

#endif
