#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_REDIAL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_REDIAL_H

#include "plexus/io/detail/slot_state.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/slot_identity.h"
#include "plexus/io/detail/slot_relocation.h"

#include "plexus/io/io_error.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/handshake_protocol.h"
#include "plexus/io/session_build_context.h"

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class slot_redial
{
public:
    slot_redial(slot_state<Policy, Transport, Clock> &state, slot_identity<Policy, Transport, Clock> &identity, slot_relocation<Policy, Transport, Clock> &relocation,
                session_build_context<Policy> &build)
            : m_dead(false)
            , m_dropped(false)
            , m_build(build)
            , m_state(state)
            , m_identity(identity)
            , m_relocation(relocation)
    {
    }

    slot_redial(const slot_redial &)            = delete;
    slot_redial &operator=(const slot_redial &) = delete;

    bool dead() const noexcept
    {
        return m_dead;
    }

    void wire_redial()
    {
        m_state.driver.on_redial(
                [this]
                {
                    if(m_state.session)
                        m_state.session->tear_down();
                });
    }

    // The driver has given up on the old address, so a peer that has moved is dead only if its new one is refused.
    void wire_dead()
    {
        m_state.driver.on_dead(
                [this]
                {
                    if(!m_relocation.pending())
                        return die();
                    m_relocation.post_follow(
                            [this]
                            {
                                if(!m_state.driver.redial_denied() && !m_state.driver.dialing())
                                    die();
                            });
                });
    }

    void deny_redial()
    {
        m_state.driver.deny_redial();
        end_dropped();
    }

    // Only a redial tears a dropped session down, so one whose redial is denied, or gives way to a new address, ends here.
    void end_dropped()
    {
        const bool abandoned = m_state.driver.redial_denied() || m_relocation.pending();
        if(m_dropped && abandoned && m_state.session && !m_state.session->pending().closing())
            m_state.session->tear_down();
    }

    // The driver times a dial out by canceling it, which the transport reports here, so a moved peer is followed then too.
    void note_dial_failed(io_error e)
    {
        m_state.driver.notify_dial_failed(e);
        if(m_relocation.pending())
            m_relocation.post_follow([] {});
    }

    void wire_drop(session_hooks &hooks, bool inbound)
    {
        m_dropped = false;
        if(inbound)
            wire_inbound_drop(hooks);
        else
            wire_dialed_drop(hooks);
    }

    void note_dial_connected(const lifecycle_event &ev)
    {
        if(ev.kind != peer_kind::dialed || (ev.edge != lifecycle_edge::connected && ev.edge != lifecycle_edge::reconnected))
            return;
        m_dead = false;
        m_state.driver.note_connected();
    }

    // An expired handshake is a failed attempt of the dial that built the session, unless its drop already reported it. It
    // runs after the rejected edge reaches the engine, so a surrender's dead edge follows it.
    void note_dial_expired(const lifecycle_event &ev)
    {
        if(!detail::is_expired_dial(ev) || m_dropped)
            return;
        m_dropped = true;
        m_state.driver.notify_dial_failed(io_error::timed_out);
    }

private:
    bool m_dead;
    bool m_dropped;
    session_build_context<Policy> &m_build;
    slot_state<Policy, Transport, Clock> &m_state;
    slot_identity<Policy, Transport, Clock> &m_identity;
    slot_relocation<Policy, Transport, Clock> &m_relocation;

    // The driver reports dead from its own stack frame while it lives in the slot, so the slot is marked dead, never erased
    // here. A session the surrender leaves live is torn down first, so its disconnected edge precedes the dead edge.
    void die()
    {
        if(m_state.session && !m_state.session->pending().closing())
            m_state.session->tear_down();
        m_dead = true;
        fire_dead();
    }

    // Set only on dialed slots — an accepted slot owns no redial. The slot outlives the session that holds
    // this closure, and keeps its address when it is re-filed under another key.
    void wire_dialed_drop(session_hooks &hooks)
    {
        hooks.on_transport_drop(
                [this]
                {
                    if(m_identity.close_if_superseded(peer_kind::dialed))
                        return;
                    m_dropped = true;
                    m_state.driver.on_channel_dropped();
                    end_dropped();
                });
    }

    // An accepted slot's drop tears down with no redial — the dialer owns reconnection.
    void wire_inbound_drop(session_hooks &hooks)
    {
        hooks.on_transport_drop(
                [this]
                {
                    if(m_state.session && !m_identity.close_if_superseded(peer_kind::accepted))
                        m_state.session->tear_down();
                });
    }

    // The session may already be torn down, so the slot owns this edge.
    void fire_dead()
    {
        if(!m_build.on_lifecycle)
            return;
        m_build.on_lifecycle(
                lifecycle_event{lifecycle_edge::dead, m_state.record.peer_id, m_state.record.node_name, peer_kind::dialed, handshake_outcome::none, disconnect_cause::unspecified});
    }
};

}

#endif
