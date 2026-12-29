#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_ADMISSION_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_ADMISSION_H

#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/handshake_window.h"
#include "plexus/io/detail/handshake_replies.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/security_seam.h"
#include "plexus/io/session_state.h"
#include "plexus/io/host_fingerprint.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/policy.h"

#include <cstdint>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class handshake_admission
{
    using session_type = peer_session<Policy>;
    using channel_type = typename Policy::byte_channel_type;

public:
    handshake_admission(session_type &session, session_hooks &hooks, bool is_inbound_bootstrap, const handshake_fsm &fsm, handshake_replies<Policy> &replies,
                        attach_negotiator<Policy> &negotiator, handshake_window<Policy> &window, std::uint64_t &session_id, peer_context<Policy> &ctx, channel_type &channel)
            : m_hooks(hooks)
            , m_channel(channel)
            , m_session(session)
            , m_fsm(fsm)
            , m_is_inbound_bootstrap(is_inbound_bootstrap)
            , m_ctx(ctx)
            , m_session_id(session_id)
            , m_window(window)
            , m_replies(replies)
            , m_negotiator(negotiator)
    {
    }

    handshake_admission(const handshake_admission &)            = delete;
    handshake_admission &operator=(const handshake_admission &) = delete;

    peer_kind kind() const noexcept
    {
        return m_is_inbound_bootstrap ? peer_kind::accepted : peer_kind::dialed;
    }

    // Install-once: a second complete (the simultaneous-connect tail) no-ops, as does one while the keys await
    // confirmation. A bootstrap inbound still sends the accept response — that is how the dialer learns it was
    // accepted and mints its own epoch. A response that fails to send may end the session before it returns.
    void on_complete()
    {
        if(m_session.status().is_complete() || m_window.awaiting_confirmation())
            return;
        if(m_is_inbound_bootstrap && !m_replies.send_response(handshake_outcome::accept_inbound))
            return m_replies.refuse_degraded();
        if(ended())
            return;
        m_window.cancel();
        m_session_id = m_ctx.epochs.next();
        record_same_host();
        admit();
    }

    // After the install only a frame that opened under the session keys reaches the session, so the first one confirms
    // them; over TLS or DTLS it is the first frame after the channel secured itself.
    void confirm_key()
    {
        if(!m_window.awaiting_confirmation())
            return;
        m_window.cancel();
        if(hook_admits())
            m_session.establishment(engine_internal_t{}).establish(engine_internal_t{});
    }

private:
    session_hooks &m_hooks;
    channel_type &m_channel;
    session_type &m_session;
    const handshake_fsm &m_fsm;
    bool m_is_inbound_bootstrap;
    peer_context<Policy> &m_ctx;
    std::uint64_t &m_session_id;
    handshake_window<Policy> &m_window;
    handshake_replies<Policy> &m_replies;
    attach_negotiator<Policy> &m_negotiator;

    bool ended() const noexcept
    {
        return has_ended(m_session.lifecycle(engine_internal_t{}).state);
    }

    // A null/absent peer fingerprint is conservatively NOT same-host.
    void record_same_host() noexcept
    {
        m_ctx.same_host = is_same_host(m_fsm.last_seen_peer_fingerprint(), m_fsm.local_fingerprint());
    }

    // A refused session is demoted. The hook may tear the session down, which then stays closed whatever the hook answers.
    bool hook_admits()
    {
        const bool refused = m_hooks.admit_refused(m_session.status().peer_identity(), kind());
        if(ended())
            return false;
        if(refused)
            m_session.demote_loser(engine_internal_t{});
        return !refused;
    }

    // The dialer's request carries no proof of the key, so an accepted secured session is held unannounced, unfiled and
    // out of the dedup until its keys confirm.
    void admit()
    {
        const bool held = m_negotiator.engaged() && kind() == peer_kind::accepted;
        if(!held && !hook_admits())
            return;
        if(const install_result result = m_negotiator.install_on_accept(engine_internal_t{}, channel_is_self_securing()); result != install_result::installed)
            return result == install_result::no_hook ? m_replies.refuse_posture() : m_replies.refuse_degraded();
        if(held)
            return m_window.await_confirmation([&session = m_session] { session.quiet_tear_down(engine_internal_t{}); });
        m_session.establishment(engine_internal_t{}).establish(engine_internal_t{});
    }

    // A transport that already provides authenticated encryption; the AEAD decorator decorates
    // only plaintext network channels.
    bool channel_is_self_securing() const
    {
        return self_securing_scheme(m_channel.remote_endpoint().scheme);
    }
};

}

#endif
