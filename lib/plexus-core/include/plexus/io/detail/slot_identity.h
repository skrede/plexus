#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_IDENTITY_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_IDENTITY_H

#include "plexus/io/detail/slot_state.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/slot_relocation.h"
#include "plexus/io/detail/peer_session_dedup.h"

#include "plexus/io/node_name.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/session_build_context.h"

#include "plexus/node_id.h"

#include <string>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class session_slot;

template<typename Policy, typename Transport, typename Clock>
class slot_table;

template<typename Policy, typename Transport, typename Clock>
class slot_identity
{
    using slot_type  = session_slot<Policy, Transport, Clock>;
    using table_type = slot_table<Policy, Transport, Clock>;

public:
    slot_identity(slot_type &slot, table_type &table, session_build_context<Policy> &build, slot_state<Policy, Transport, Clock> &state,
                  slot_relocation<Policy, Transport, Clock> &relocation)
            : m_slot(slot)
            , m_table(table)
            , m_build(build)
            , m_state(state)
            , m_relocation(relocation)
    {
    }

    slot_identity(const slot_identity &)            = delete;
    slot_identity &operator=(const slot_identity &) = delete;

    void rename(const node_id &id)
    {
        m_state.record.peer_id   = id;
        m_state.record.node_name = node_name_of(id);
        if(m_state.session)
            m_state.session->delivery(engine_internal_t{}).adopt_peer_name(engine_internal_t{}, m_state.record.node_name);
    }

    // A dialed slot whose peer proved an identity other than its card's leaves service and releases its endpoint to
    // whichever identity answers there. Its card waits for a fresh one, which dials through a fresh slot, unless one that
    // moved the peer is already waiting.
    void track_identity_claim(const lifecycle_event &ev)
    {
        if(ev.edge == lifecycle_edge::connected || ev.edge == lifecycle_edge::reconnected)
            m_state.record.claim_released = false;
        if(!detail::is_misidentified_dial(ev))
            return;
        m_state.record.claim_released = true;
        if(!m_relocation.follow())
            m_table.leave_service(m_slot);
    }

    // The session that completes second for a proven identity resolves the pair. A dialed session is never relabeled: its
    // key is what hang_up and the expected identity read.
    bool admit_complete(const node_id &proven, peer_kind kind)
    {
        slot_type *incumbent = this->incumbent(proven);
        if(incumbent != nullptr && !newcomer_survives(*incumbent, proven, kind))
            return false;
        if(kind == peer_kind::accepted)
            m_table.take_identity(m_slot, proven);
        return true;
    }

    // The remote's close of a crossed pair's loser is no failure, so its drop is closed quietly instead of redialed.
    bool close_if_superseded(peer_kind kind)
    {
        if(!superseded())
            return false;
        if(kind == peer_kind::dialed)
            m_state.driver.deny_redial();
        m_state.session->quiet_tear_down(engine_internal_t{});
        return true;
    }

    // A duplicate of a surviving session closes quietly. Otherwise the stale session is torn down at once, so its
    // disconnected edge precedes the redial its dialed slot then schedules.
    void tear_down_stale(disconnect_cause cause)
    {
        if(!m_state.session || !m_state.session->status().is_complete())
            return;
        const peer_kind kind = m_state.session->handshake(engine_internal_t{}).kind(engine_internal_t{});
        if(close_if_superseded(kind))
            return;
        m_state.session->tear_down_with_cause(engine_internal_t{}, cause);
        // A call that the teardown ended may have dialed the peer again from its callback, and that dial is the redial.
        if(kind == peer_kind::dialed && !m_state.driver.dialing())
            m_state.driver.on_channel_dropped();
    }

private:
    slot_type &m_slot;
    table_type &m_table;
    session_build_context<Policy> &m_build;
    slot_state<Policy, Transport, Clock> &m_state;
    slot_relocation<Policy, Transport, Clock> &m_relocation;

    bool superseded() const
    {
        if(!m_state.session)
            return false;
        const peer_session<Policy> &s = *m_state.session;
        if(s.lifecycle(engine_internal_t{}).is_demoted(engine_internal_t{}))
            return true;
        bool other = false;
        if(s.status().is_complete())
            m_table.for_each_connected([&](const node_id &, const peer_session<Policy> &o) { other = other || (&o != &s && o.status().peer_identity() == s.status().peer_identity()); });
        return other;
    }

    slot_type *incumbent(const node_id &proven)
    {
        for(const auto &[key, other] : m_table.slots())
        {
            const auto &s = other->session();
            if(other.get() != &m_slot && s && s->status().is_complete() && s->status().peer_identity() == proven)
                return other.get();
        }
        return nullptr;
    }

    // A crossed pair keeps the kind the id tie-break names at both ends. Of two sessions of one kind the newer wins: the
    // older is what a restarted peer left behind, or a second dial that reached the same host.
    bool newcomer_survives(slot_type &incumbent, const node_id &proven, peer_kind kind)
    {
        const bool crossed   = incumbent.session()->handshake(engine_internal_t{}).kind(engine_internal_t{}) != kind;
        const peer_kind kept = crossed ? detail::kept_kind(m_build.fsm_cfg.self_id, proven) : kind;
        detail::warn_resolution(m_build.logger, proven, kept, crossed);
        if(kept != kind)
        {
            if(kind == peer_kind::dialed)
                m_table.leave_service(m_slot);
            return false;
        }
        supersede(incumbent, kind == peer_kind::accepted ? node_name_of(proven) : m_state.record.node_name);
        return true;
    }

    // The loser is retired under its own label and leaves service under a fresh one before the survivor reports, so the
    // survivor writes its entries after the loser's are gone, and the loser's delayed teardown cannot reach a shared name.
    void supersede(slot_type &incumbent, const std::string &survivor_name)
    {
        peer_session<Policy> &loser = *incumbent.session();
        detail::fold_demand(m_build, loser.status().msg_peer().node_name, survivor_name);
        if(m_build.on_session_superseded)
            m_build.on_session_superseded(incumbent.record().peer_id, loser.status().msg_peer().node_name, survivor_name);
        loser.demote_loser(engine_internal_t{});
        m_table.leave_service(incumbent);
    }
};

}

#endif
