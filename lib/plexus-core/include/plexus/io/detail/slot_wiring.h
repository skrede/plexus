#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_WIRING_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_WIRING_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/slot_state.h"
#include "plexus/io/detail/slot_redial.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/slot_identity.h"
#include "plexus/io/detail/engine_internal.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/endpoint_id.h"
#include "plexus/io/message_info.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/security_seam.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/handshake_protocol.h"
#include "plexus/io/session_build_context.h"
#include "plexus/io/reliability_requirement.h"

#include "plexus/io/security/attach_credentials.h"

#include "plexus/node_id.h"

#include <span>
#include <cstddef>
#include <string_view>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class slot_wiring
{
public:
    slot_wiring(slot_state<Policy, Transport, Clock> &state, slot_redial<Policy, Transport, Clock> &redial, slot_identity<Policy, Transport, Clock> &identity,
                session_build_context<Policy> &build)
            : m_build(build)
            , m_state(state)
            , m_redial(redial)
            , m_identity(identity)
    {
    }

    slot_wiring(const slot_wiring &)            = delete;
    slot_wiring &operator=(const slot_wiring &) = delete;

    void emplace(bool inbound)
    {
        handshake_fsm_config fsm_cfg = m_build.fsm_cfg;
        fsm_cfg.expected_peer_id     = expected_identity(m_state.record, inbound);
        m_state.session.emplace(m_state.record, m_build.executor, fsm_cfg, m_build.handshake_timeout, m_build.messages, m_build.procedures, inbound, m_build.logger);
        session_hooks &hooks = m_state.session->hooks(engine_internal_t{});
        m_redial.wire_drop(hooks, inbound);
        wire_observer(hooks);
        wire_admit_complete(hooks);
        wire_frame_drops(hooks);
        wire_message_route(hooks);
        wire_object_route(hooks);
        wire_security();
        if(scheme_is_best_effort(m_state.record.channel->remote_endpoint().scheme))
            m_state.session->subscribes().configure(m_build.subscribe_retry);
        m_state.session->start();
    }

private:
    session_build_context<Policy> &m_build;
    slot_state<Policy, Transport, Clock> &m_state;
    slot_redial<Policy, Transport, Clock> &m_redial;
    slot_identity<Policy, Transport, Clock> &m_identity;

    // dial(ep) keys its slot by the endpoint and learns the peer's id in the handshake, so only a slot keyed by a
    // discovered id has an identity to expect.
    static node_id expected_identity(const peer_context<Policy> &r, bool inbound) noexcept
    {
        if(inbound || r.peer_id == endpoint_id(r.dial_endpoint))
            return node_id{};
        return r.peer_id;
    }

    void wire_observer(session_hooks &hooks)
    {
        hooks.on_lifecycle(
                [this](const lifecycle_event &ev)
                {
                    m_redial.note_dial_connected(ev);
                    if(m_build.on_lifecycle)
                        m_build.on_lifecycle(ev);
                    m_identity.track_identity_claim(ev);
                    m_redial.note_dial_expired(ev);
                });
        wire_peer_notes(hooks);
        hooks.on_security([&build = m_build](const security_event &ev) { build.session_observer.on_security(ev); });
    }

    void wire_admit_complete(session_hooks &hooks)
    {
        hooks.on_admit_complete([this](const node_id &proven, peer_kind kind) { return m_identity.admit_complete(proven, kind); });
    }

    void wire_peer_notes(session_hooks &hooks)
    {
        hooks.on_stamp_seen(
                [&build = m_build](const node_id &id)
                {
                    if(build.on_stamp_seen)
                        build.on_stamp_seen(id);
                });
        m_state.session->sender().set_declines_relay(m_build.declines_relay);
        hooks.on_decline_seen(
                [&build = m_build](const node_id &id, bool declines)
                {
                    if(build.on_decline_seen)
                        build.on_decline_seen(id, declines);
                });
    }

    void wire_frame_drops(session_hooks &hooks)
    {
        hooks.on_frame_dropped(
                [&build = m_build](const drop_event &ev)
                {
                    if(build.on_frame_dropped)
                        build.on_frame_dropped(ev);
                });
    }

    // Re-threaded on every reconnect rebuild: the per-session receive seam is lost on a rebuild,
    // the node-shared route is not.
    void wire_message_route(session_hooks &hooks)
    {
        hooks.on_message_route(
                [&build = m_build](std::string_view fqn, std::span<const std::byte> data, const message_info &mi)
                {
                    if(build.on_message)
                        build.on_message(fqn, data, mi);
                });
    }

    void wire_object_route(session_hooks &hooks)
    {
        hooks.on_object_route(
                [&build = m_build](std::string_view fqn, const object_carrier &c)
                {
                    if(build.on_object)
                        build.on_object(fqn, c);
                });
    }

    // The session is destroyed before its channel is retired, and the seam and the build context outlive every
    // incarnation, so the captured lower-channel reference stays valid. No factory leaves the hook absent, so a
    // security-engaged accept over plaintext is refused fail-closed rather than running in cleartext. Each incarnation
    // gets its own prover and entropy before start() primes its nonce, so a rebuild never replays one.
    void wire_security()
    {
        if(const security::attach_credentials *creds = m_build.credentials)
        {
            m_state.session->negotiator().set_attach_entropy(creds->make_entropy());
            m_state.session->negotiator().set_attach_prover(creds->make_prover());
        }
        m_state.session->negotiator().set_security_seam(&m_build.install_security);
        if(m_build.install_security_factory)
        {
            auto &lower = *m_state.record.channel;
            m_state.session->negotiator().on_install_security([&build = m_build, &lower](const security_negotiation &neg) { return build.install_security_factory(lower, neg); });
        }
    }
};

}

#endif
