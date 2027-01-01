#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_REDIAL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_REDIAL_H

#include "plexus/io/detail/slot_state.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/slot_identity.h"
#include "plexus/io/detail/slot_relocation.h"

#include "plexus/io/io_error.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/redial_state.h"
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
            : m_build(build)
            , m_state(state)
            , m_identity(identity)
            , m_relocation(relocation)
    {
    }

    slot_redial(const slot_redial &)            = delete;
    slot_redial &operator=(const slot_redial &) = delete;

    void wire_redial()
    {
        m_state.driver.on_redial(
                [this]
                {
                    if(m_state.session && !m_state.session->pending().closing())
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
        const bool waited = waits_for_redial();
        m_state.driver.deny_redial();
        if(waited)
            end_dropped_handshake();
    }

    // A slot that only waits for its redial makes way for a new address at once.
    void make_way()
    {
        if(!waits_for_redial() || !m_relocation.pending())
            return;
        end_dropped_handshake();
        m_relocation.post_follow([] {});
    }

    // The driver times a dial out by canceling it, which the transport reports here, so a moved peer is followed then too.
    void note_dial_failed(io_error e, dial_token token)
    {
        m_state.driver.notify_dial_failed(e, token);
        if(m_relocation.pending())
            m_relocation.post_follow([] {});
    }

    void wire_drop(session_hooks &hooks, bool inbound)
    {
        if(inbound)
            wire_inbound_drop(hooks);
        else
            wire_dialed_drop(hooks);
    }

    void note_dial_connected(const lifecycle_event &ev)
    {
        if(ev.kind != peer_kind::dialed || (ev.edge != lifecycle_edge::connected && ev.edge != lifecycle_edge::reconnected))
            return;
        m_state.driver.note_connected();
    }

    // An expired handshake is a failed attempt of the dial that built the session, unless its drop already reported it. It
    // runs after the rejected edge reaches the engine, so a surrender's dead edge follows it.
    void note_dial_expired(const lifecycle_event &ev)
    {
        if(detail::is_expired_dial(ev) && m_state.driver.state() == redial_state::handed_over)
            m_state.driver.notify_dial_failed(io_error::timed_out);
    }

private:
    session_build_context<Policy> &m_build;
    slot_state<Policy, Transport, Clock> &m_state;
    slot_identity<Policy, Transport, Clock> &m_identity;
    slot_relocation<Policy, Transport, Clock> &m_relocation;

    bool waits_for_redial() const noexcept
    {
        return m_state.driver.state() == redial_state::backing_off;
    }

    // A handshake whose channel dropped keeps its window until the redial replaces it; it ends here when none will.
    void end_dropped_handshake()
    {
        if((!waits_for_redial() || m_relocation.pending()) && m_state.session && !m_state.session->pending().closing())
            m_state.session->tear_down();
    }

    // The teardown completes the outstanding calls, and one that dials the peer again from its callback must find the
    // drop already counted, or its dial would be taken for the dropped one.
    void end_dialed()
    {
        if(m_identity.close_if_superseded(peer_kind::dialed))
            return;
        m_state.driver.on_channel_dropped();
        if(m_state.session && m_state.session->status().is_complete())
            m_state.session->tear_down();
        end_dropped_handshake();
    }

    // The driver reports dead from its own stack frame while it lives in the slot, so the slot is never erased here. A
    // session the surrender leaves live is torn down first, so its disconnected edge precedes the dead edge.
    void die()
    {
        if(m_state.session && !m_state.session->pending().closing())
            m_state.session->tear_down();
        fire_dead();
    }

    // Set only on dialed slots — an accepted slot owns no redial. The slot outlives the session that holds
    // this closure, and keeps its address when it is re-filed under another key.
    void wire_dialed_drop(session_hooks &hooks)
    {
        hooks.on_transport_drop([this](io_error) { end_dialed(); });
        m_state.session->intake().on_protocol_close([this](disconnect_cause) { end_dialed(); });
    }

    // An accepted slot's drop tears down with no redial — the dialer owns reconnection.
    void wire_inbound_drop(session_hooks &hooks)
    {
        hooks.on_transport_drop(
                [this](io_error)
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
