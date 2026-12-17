#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_REPLIES_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_REPLIES_H

#include "plexus/io/detail/control_sender.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/engine_internal.h"

#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/close_cause.h"

#include "plexus/policy.h"

#include <cstdint>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

inline wire::handshake_status status_for(handshake_outcome outcome) noexcept
{
    switch(outcome)
    {
        case handshake_outcome::reject_version:
            return wire::handshake_status::version_incompatible;
        case handshake_outcome::reject_identity:
            return wire::handshake_status::identity_conflict;
        case handshake_outcome::reject_unauthorized:
            return wire::handshake_status::unauthorized;
        default:
            return wire::handshake_status::accepted;
    }
}

template<typename Policy>
class handshake_replies
{
    using session_type = peer_session<Policy>;

public:
    handshake_replies(session_type &session, attach_negotiator<Policy> &negotiator, const handshake_fsm_config &fsm_cfg, control_sender<Policy> &sender, session_events<Policy> &events)
            : m_session(session)
            , m_sender(sender)
            , m_events(events)
            , m_fsm_cfg(fsm_cfg)
            , m_negotiator(negotiator)
    {
    }

    handshake_replies(const handshake_replies &)            = delete;
    handshake_replies &operator=(const handshake_replies &) = delete;

    bool send_request()
    {
        if(m_negotiator.crypto_degraded())
            return false;
        wire::encode_handshake_request_into(m_sender.payload(), self_request());
        m_sender.send(engine_internal_t{}, wire::msg_type::handshake_req);
        return true;
    }

    // The response is the one leg the local node proves on: a request carries no proof (a 1-RTT
    // PSK dialer cannot prove before seeing the responder's nonce). The proof MACs the dialer's
    // facts-view so the dialer, recomputing under the shared PSK with its mirror view, matches.
    // Nothing is sent when the local RNG or MAC failed.
    bool send_response(handshake_outcome outcome)
    {
        const auto proof = m_negotiator.response_proof(engine_internal_t{});
        if(!proof || m_negotiator.crypto_degraded())
            return false;
        const auto r = self_request();
        wire::handshake_response resp{.id                       = r.id,
                                      .version_major            = r.version_major,
                                      .version_minor            = r.version_minor,
                                      .compatible_version_major = r.compatible_version_major,
                                      .compatible_version_minor = r.compatible_version_minor,
                                      .protocol_version         = r.protocol_version,
                                      .fingerprint              = r.fingerprint,
                                      .key_id                   = r.key_id,
                                      .own_nonce                = r.own_nonce,
                                      .cipher_offer             = r.cipher_offer,
                                      .chosen_cipher            = r.chosen_cipher,
                                      .proof                    = *proof,
                                      .status                   = status_for(outcome)};
        wire::encode_handshake_response_into(m_sender.payload(), resp);
        m_sender.send(engine_internal_t{}, wire::msg_type::handshake_resp);
        return true;
    }

    void refuse_posture()
    {
        m_negotiator.clear_identity(engine_internal_t{});
        m_events.fire_lifecycle(lifecycle_edge::rejected, handshake_outcome::reject_unauthorized);
        m_events.fire_security(security_kind::posture_mismatch);
        m_session.close_for_protocol_error(wire::close_cause::invalid_magic);
    }

    // A failed local RNG or MAC is refused before anything derived from it is sent or completes the
    // session, and its event names the local side so the refusal is never blamed on the peer.
    void refuse_degraded()
    {
        m_negotiator.clear_identity(engine_internal_t{});
        m_events.fire_lifecycle(lifecycle_edge::rejected, handshake_outcome::reject_unauthorized);
        m_events.fire_security(security_kind::local_crypto_failure);
        m_session.close_for_protocol_error(wire::close_cause::invalid_magic);
    }

    // Fire rejected carrying the refusal reason BEFORE the close. An abort is an un-established
    // session, so tear_down's prior-complete guard suppresses disconnected — only rejected fires.
    void on_abort(handshake_outcome reason)
    {
        m_events.fire_lifecycle(lifecycle_edge::rejected, reason);
        if(reason == handshake_outcome::reject_unauthorized)
            m_events.fire_security(m_negotiator.classify_unauthorized());
        m_session.close_for_protocol_error(wire::close_cause::invalid_magic);
    }

    // An established session is closed, never rejected: it already announced connected, so its
    // teardown fires disconnected and the proven identity stays readable until then.
    void on_established_abort(handshake_outcome reason)
    {
        if(reason == handshake_outcome::reject_identity)
            return on_identity_changed();
        m_session.close_for_protocol_error(wire::close_cause::invalid_magic);
    }

private:
    session_type &m_session;
    control_sender<Policy> &m_sender;
    session_events<Policy> &m_events;
    const handshake_fsm_config &m_fsm_cfg;
    attach_negotiator<Policy> &m_negotiator;

    // A secured node advertises its AEAD posture in cipher_offer/chosen so the peer's posture gate
    // sees a secured-vs-secured pair; a plain node leaves them zero.
    wire::handshake_request self_request() const noexcept
    {
        const std::uint8_t offer = m_negotiator.cipher_offer();
        return {.id                       = m_fsm_cfg.self_id,
                .version_major            = m_fsm_cfg.version_major,
                .version_minor            = m_fsm_cfg.version_minor,
                .compatible_version_major = m_fsm_cfg.compatible_version_major,
                .compatible_version_minor = m_fsm_cfg.compatible_version_minor,
                .protocol_version         = wire::k_protocol_version,
                .fingerprint              = m_fsm_cfg.local_fingerprint.value,
                .key_id                   = m_negotiator.material().key_id(),
                .own_nonce                = m_negotiator.material().own_nonce(),
                .cipher_offer             = offer,
                .chosen_cipher            = offer,
                .proof                    = {}};
    }

    void on_identity_changed()
    {
        m_events.fire_security(security_kind::identity_changed);
        m_session.close_for_protocol_error(wire::close_cause::invalid_magic);
    }
};

}

#endif
