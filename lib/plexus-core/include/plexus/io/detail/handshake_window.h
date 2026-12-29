#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_WINDOW_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_WINDOW_H

#include "plexus/io/detail/warn_line.h"
#include "plexus/io/detail/timed_wait.h"
#include "plexus/io/detail/handshake_replies.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/session_state.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/log/logger.h"

#include "plexus/policy.h"

#include <chrono>
#include <utility>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

// Both waits run on the session's one timer, so starting either ends the other. A caller's last step runs only at an
// expiry that still ends something.
template<typename Policy>
class handshake_window
{
    using session_type = peer_session<Policy>;
    using channel_type = typename Policy::byte_channel_type;

public:
    handshake_window(session_type &session, bool is_inbound_bootstrap, handshake_fsm &fsm, handshake_replies<Policy> &replies, timed_wait<typename Policy::timer_type> &timer,
                     const std::chrono::nanoseconds &timeout, session_state &state, channel_type &channel, log::logger &logger)
            : m_fsm(fsm)
            , m_logger(logger)
            , m_state(state)
            , m_channel(channel)
            , m_session(session)
            , m_is_inbound_bootstrap(is_inbound_bootstrap)
            , m_replies(replies)
            , m_timeout(timeout)
            , m_timer(timer)
    {
    }

    handshake_window(const handshake_window &)            = delete;
    handshake_window &operator=(const handshake_window &) = delete;

    // False again once the wait ends, so a frame handled while the admission is still being asked confirms nothing.
    bool awaiting_confirmation() const noexcept
    {
        return m_state == session_state::awaiting_confirm && m_timer.armed();
    }

    template<typename OnTimeout>
    void arm(OnTimeout on_timeout)
    {
        m_timer.arm(m_timeout, [this, on_timeout = std::move(on_timeout)]() mutable { expire(std::move(on_timeout)); });
    }

    // The expiry is quiet: a rejected edge would name an identity the claimant may have taken from a real peer.
    template<typename Close>
    void await_confirmation(Close close)
    {
        if(!has_ended(m_state))
            m_state = session_state::awaiting_confirm;
        m_timer.arm(m_timeout,
                    [this, close = std::move(close)]() mutable
                    {
                        if(m_state != session_state::awaiting_confirm)
                            return;
                        warn_unconfirmed();
                        close();
                    });
    }

    void cancel()
    {
        m_timer.cancel();
    }

private:
    handshake_fsm &m_fsm;
    log::logger &m_logger;
    session_state &m_state;
    channel_type &m_channel;
    session_type &m_session;
    bool m_is_inbound_bootstrap;
    handshake_replies<Policy> &m_replies;
    const std::chrono::nanoseconds &m_timeout;
    timed_wait<typename Policy::timer_type> &m_timer;

    template<typename OnTimeout>
    void expire(OnTimeout on_timeout)
    {
        const fsm_step_result step = m_fsm.on_timeout();
        if(step.action == fsm_action::none && dialer_never_spoke())
            return m_replies.on_abort(handshake_outcome::none);
        on_timeout(step);
        // A bounded handshake re-send keeps the window open: re-arm here so a subsequent loss is also bounded. One that
        // fails to send may have ended the session.
        if(step.action == fsm_action::send_request && !has_ended(m_state))
            arm(std::move(on_timeout));
    }

    // An accepted session still waiting for its request is aborted as an expired dial is, unless its link is
    // point-to-point: that listen delivered the only channel, so it waits for its dialer.
    bool dialer_never_spoke() const
    {
        return m_is_inbound_bootstrap && !m_session.status().is_complete() && !point_to_point_scheme(m_channel.remote_endpoint().scheme);
    }

    void warn_unconfirmed()
    {
        warn_line line;
        line.append("plexus: unconfirmed session claiming ");
        line.append_id(m_session.status().peer_identity());
        line.append(" closed at the handshake timeout");
        m_logger.warn(line.view());
    }
};

}

#endif
