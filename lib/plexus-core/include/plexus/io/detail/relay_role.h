#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_RELAY_ROLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_RELAY_ROLE_H

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/relay_splice.h"

#include "plexus/io/report_options.h"
#include "plexus/io/forward_options.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/wire/peer_report.h"

#include "plexus/node_id.h"

#include <cstddef>

namespace plexus::io::detail {

template<typename Policy, typename Registry, typename Routes, typename Emitter, typename Splice>
class relay_role
{
    using session_type = typename Registry::session_type;

public:
    relay_role(message_forwarder<Policy> &messages, Registry &registry, const Routes &routes, const report_universe_ctx &report, const pending_ops &ops, const node_id &self,
               const forward_ctx &forward)
            : m_emitter()
            , m_registry(registry)
            , m_self(self)
            , m_routes(routes)
            , m_ops(ops)
            , m_report(report)
            , m_messages(messages)
            , m_splice(messages, registry, routes, forward)
    {
    }

    relay_role(const relay_role &)            = delete;
    relay_role &operator=(const relay_role &) = delete;

    template<typename Coordinator>
    void install(Coordinator &coordinator)
    {
        m_splice.install(coordinator);
    }

    void withdraw(const node_id &origin)
    {
        m_emitter.withdraw(origin, [this](const wire::peer_report &pr) { broadcast(pr); });
    }

    // Re-assert every held report on the relay's heartbeat cadence so a downstream row for a
    // still-live-but-idle origin refreshes before it ages out at awareness_ttl. Relay-only: the null
    // emitter twin makes this a no-op, so a non-relay node still emits nothing.
    void reassert()
    {
        m_emitter.reassert([this](const wire::peer_report &pr) { broadcast(pr); });
    }

    // The emit seam a newly-completed session runs: hand it every origin already reported (skipping a
    // report about its own peer) the way redeclare_all replays declarations, then lift the just-
    // attached peer as an origin and assert it to the rest. A non-relay node threads the null twin, so
    // both calls are no-ops and no peer_report leaves the wire. A replay whose send ended the session leaves no origin.
    void on_ready(const node_id &id)
    {
        session_type *fresh = m_registry.directory().live_session_for(id);
        if(fresh == nullptr)
            return;
        const node_id peer = fresh->status().peer_identity();
        m_emitter.replay(peer, [this, fresh](const wire::peer_report &pr) { send(*fresh, pr); });
        if(fresh->status().is_complete())
            note_origin(peer);
    }

    // Re-lift an already-attached origin whose topic table changed, so a late or updated declaration
    // re-announces downstream. Only a directly-attached origin (never self, never a via-only reported
    // candidate) is a relay source.
    void maybe_refresh(const node_id &node)
    {
        if(node == m_self || !m_registry.directory().any_session_for(node))
            return;
        note_origin(node);
    }

    // A peer's heartbeat carries its cooperative decline posture. Only a transition acts (the carrier is
    // level): a fresh decline withdraws an already-emitted report and, held in the emitter, keeps a later
    // note_origin from re-announcing it; an un-decline re-lifts the origin so its offer returns for free.
    void note_decline(const node_id &peer, bool declines)
    {
        if(!m_emitter.mark_decline(peer, declines))
            return;
        if(declines)
            withdraw(peer);
        else
            maybe_refresh(peer);
    }

    void clear_decline(const node_id &peer)
    {
        m_emitter.clear_decline(peer);
    }

    std::size_t reported_count() const noexcept
    {
        return m_emitter.reported_count();
    }

    bool reports(const node_id &origin) const noexcept
    {
        return m_emitter.reports(origin);
    }

    bool declines(const node_id &peer) const noexcept
    {
        return m_emitter.declines(peer);
    }

private:
    Emitter m_emitter;
    Registry &m_registry;
    const node_id &m_self;
    const Routes &m_routes;
    const pending_ops &m_ops;
    const report_universe_ctx &m_report;
    message_forwarder<Policy> &m_messages;
    relay_splice<Policy, Registry, Routes, Splice> m_splice;

    void send(session_type &s, const wire::peer_report &pr)
    {
        if(s.status().peer_identity() != pr.origin && !m_emitter.declines(s.status().peer_identity()))
            m_messages.send_peer_report(s.status().msg_peer().channel, wire::encode_peer_report(pr));
    }

    // Send one report to every connected session but the origin's own — an origin is never announced
    // back to itself. The encode is per-broadcast, off the emitted report only. A closing relay sends
    // none: its sessions end together, and a withdrawal would tell a peer the origin left when only
    // this path did. A send may end the origin's own session: its row is withdrawn then, and the rest of the walk must
    // neither read the report nor revive the origin at the peers that were told.
    void broadcast(const wire::peer_report &pr)
    {
        if(m_ops.closing())
            return;
        auto bytes           = wire::encode_peer_report(pr);
        const node_id origin = pr.origin;
        const bool retires   = (pr.flags & wire::k_peer_report_withdrawal_flag) != 0;
        m_registry.for_each_connected(
                [&](const node_id &, session_type &s)
                {
                    if(!retires && !m_emitter.reports(origin))
                        return;
                    if(s.status().peer_identity() != origin && !m_emitter.declines(s.status().peer_identity()))
                        m_messages.send_peer_report(s.status().msg_peer().channel, bytes);
                });
    }

    void note_origin(const node_id &origin)
    {
        m_emitter.note_origin(m_report, origin, m_report.universe, m_routes.topics(), [this](const wire::peer_report &pr) { broadcast(pr); });
    }
};

}

#endif
