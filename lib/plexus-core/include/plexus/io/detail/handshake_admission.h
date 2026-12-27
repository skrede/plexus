#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_ADMISSION_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_ADMISSION_H

#include "plexus/io/detail/warn_line.h"
#include "plexus/io/detail/timed_wait.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/handshake_replies.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/security_seam.h"
#include "plexus/io/host_fingerprint.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/log/logger.h"

#include "plexus/policy.h"

#include <chrono>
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
                        attach_negotiator<Policy> &negotiator, timed_wait<typename Policy::timer_type> &timer, const std::chrono::nanoseconds &timeout, const bool &torn_down,
                        std::uint64_t &session_id, peer_context<Policy> &ctx, channel_type &channel, log::logger &logger)
            : m_logger(logger)
            , m_key_unconfirmed(false)
            , m_hooks(hooks)
            , m_torn_down(torn_down)
            , m_channel(channel)
            , m_session(session)
            , m_fsm(fsm)
            , m_is_inbound_bootstrap(is_inbound_bootstrap)
            , m_ctx(ctx)
            , m_session_id(session_id)
            , m_timer(timer)
            , m_replies(replies)
            , m_negotiator(negotiator)
            , m_timeout(timeout)
    {
    }

    handshake_admission(const handshake_admission &)            = delete;
    handshake_admission &operator=(const handshake_admission &) = delete;

    peer_kind kind() const noexcept
    {
        return m_is_inbound_bootstrap ? peer_kind::accepted : peer_kind::dialed;
    }

    void reset() noexcept
    {
        m_key_unconfirmed = false;
    }

    // Install-once: a second complete (the simultaneous-connect tail) no-ops, as does one while the keys await
    // confirmation. A bootstrap inbound still sends the accept response — that is how the dialer learns it was
    // accepted and mints its own epoch.
    void on_complete()
    {
        if(m_session.status().is_complete() || m_key_unconfirmed)
            return;
        if(m_is_inbound_bootstrap && !m_replies.send_response(handshake_outcome::accept_inbound))
            return m_replies.refuse_degraded();
        m_timer.cancel();
        m_session_id = m_ctx.epochs.next();
        record_same_host();
        admit();
    }

    // After the install only a frame that opened under the session keys reaches the session, so the first one confirms
    // them; over TLS or DTLS it is the first frame after the channel secured itself.
    void confirm_key()
    {
        if(!m_key_unconfirmed)
            return;
        m_key_unconfirmed = false;
        m_timer.cancel();
        if(m_hooks.admit_refused(m_session.status().peer_identity(), kind()))
            return m_session.demote_loser(engine_internal_t{});
        m_session.establishment(engine_internal_t{}).establish(engine_internal_t{});
    }

private:
    log::logger &m_logger;
    bool m_key_unconfirmed;
    session_hooks &m_hooks;
    const bool &m_torn_down;
    channel_type &m_channel;
    session_type &m_session;
    const handshake_fsm &m_fsm;
    bool m_is_inbound_bootstrap;
    peer_context<Policy> &m_ctx;
    std::uint64_t &m_session_id;
    timed_wait<typename Policy::timer_type> &m_timer;
    handshake_replies<Policy> &m_replies;
    attach_negotiator<Policy> &m_negotiator;
    const std::chrono::nanoseconds &m_timeout;

    // A null/absent peer fingerprint is conservatively NOT same-host.
    void record_same_host() noexcept
    {
        m_ctx.same_host = is_same_host(m_fsm.last_seen_peer_fingerprint(), m_fsm.local_fingerprint());
    }

    // The dialer's request carries no proof of the key, so an accepted secured session is held unannounced, unfiled and
    // out of the dedup until its keys confirm.
    void admit()
    {
        const bool held = m_negotiator.engaged() && kind() == peer_kind::accepted;
        if(!held && m_hooks.admit_refused(m_session.status().peer_identity(), kind()))
            return m_session.demote_loser(engine_internal_t{});
        if(const install_result result = m_negotiator.install_on_accept(engine_internal_t{}, channel_is_self_securing()); result != install_result::installed)
            return result == install_result::no_hook ? m_replies.refuse_posture() : m_replies.refuse_degraded();
        if(held)
            return await_key_confirmation();
        m_session.establishment(engine_internal_t{}).establish(engine_internal_t{});
    }

    // The expiry is quiet: a rejected edge would name an identity the claimant may have taken from a real peer.
    void await_key_confirmation()
    {
        m_key_unconfirmed = true;
        m_timer.arm(m_timeout,
                    [this]
                    {
                        if(m_torn_down || !m_key_unconfirmed)
                            return;
                        warn_line line;
                        line.append("plexus: unconfirmed session claiming ");
                        line.append_id(m_session.status().peer_identity());
                        line.append(" closed at the handshake timeout");
                        m_logger.warn(line.view());
                        m_session.quiet_tear_down(engine_internal_t{});
                    });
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
