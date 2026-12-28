#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SUBSCRIBE_TRACKER_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SUBSCRIBE_TRACKER_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/subscribe_retry.h"
#include "plexus/io/detail/session_lifecycle.h"
#include "plexus/io/detail/session_establishment.h"

#include "plexus/io/peer_context.h"
#include "plexus/io/session_state.h"
#include "plexus/io/companion_event.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/subscribe_retry_options.h"

#include "plexus/log/logger.h"

#include "plexus/wire/subscribe.h"

#include "plexus/policy.h"

#include <span>
#include <cstddef>
#include <cstdint>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class subscribe_tracker
{
    using session_type = peer_session<Policy>;
    using channel_type = typename Policy::byte_channel_type;

public:
    subscribe_tracker(session_type &session, session_hooks &hooks, session_events<Policy> &events, session_establishment<Policy> &establishment, session_lifecycle<Policy> &lifecycle,
                      message_forwarder<Policy> &messages, peer_context<Policy> &ctx, channel_type &channel, log::logger &logger)
            : m_armed(false)
            , m_redeclared(false)
            , m_logger(logger)
            , m_hooks(hooks)
            , m_session(session)
            , m_outstanding(0)
            , m_retry(messages, ctx, channel)
            , m_events(events)
            , m_messages(messages)
            , m_lifecycle(lifecycle)
            , m_establishment(establishment)
    {
    }

    subscribe_tracker(const subscribe_tracker &)            = delete;
    subscribe_tracker &operator=(const subscribe_tracker &) = delete;

    // Set before start(): a subscribe already outstanding is untracked, so its response would be ignored.
    void configure(const subscribe_retry_options &cfg)
    {
        m_retry.configure(cfg);
    }

    bool idle() const noexcept
    {
        return m_outstanding == 0;
    }

    void sent(std::uint64_t topic_hash)
    {
        ++m_outstanding;
        if(m_retry.track(topic_hash))
            arm();
    }

    void reset() noexcept
    {
        m_outstanding = 0;
        m_retry.reset();
        m_armed      = false;
        m_redeclared = false;
    }

    // The acceptor's own completion-time declarations can overtake its handshake response and be dropped by a peer
    // that is not yet complete; the first established-only frame from the peer proves it is, so they go once more.
    void redeclare_once()
    {
        if(!m_retry.retries() || m_redeclared)
            return;
        m_redeclared = true;
        m_establishment.redeclare_all();
    }

    // The anti-wrap guard stays first: a response with no outstanding match is a stray/duplicate/forged frame, dropped
    // before any callback. Both injected hooks (the outcome callback, the companion hook in note_offer) may tear the
    // session down, which zeroes the outstanding count, so the decrement waits for both. A retrying session matches by
    // topic, and a re-send makes a duplicate expected, so it is quiet.
    void on_response(std::span<const std::byte> inner)
    {
        auto resp = wire::decode_subscribe_response(inner);
        if(!resp)
            return m_events.report_malformed();
        if(m_retry.retries() && !m_retry.take(resp->topic_hash))
            return;
        if(m_outstanding == 0)
            return m_logger.warn("plexus: subscribe_response with no outstanding match");
        m_hooks.surface_subscribe_outcome(*resp);
        if(!m_session.status().is_complete())
            return;
        note_offer(*resp);
        if(!m_session.status().is_complete())
            return;
        --m_outstanding;
        m_lifecycle.maybe_fire_ready(idle(), m_events);
    }

private:
    bool m_armed;
    bool m_redeclared;
    log::logger &m_logger;
    session_hooks &m_hooks;
    session_type &m_session;
    std::uint16_t m_outstanding;
    subscribe_retry<Policy> m_retry;
    session_events<Policy> &m_events;
    message_forwarder<Policy> &m_messages;
    session_lifecycle<Policy> &m_lifecycle;
    session_establishment<Policy> &m_establishment;

    void release()
    {
        if(m_outstanding != 0)
            --m_outstanding;
        m_lifecycle.maybe_fire_ready(idle(), m_events);
    }

    void exhaust(const unacked_subscribe &entry)
    {
        m_events.report_drop(drop_cause::unacknowledged, entry.topic_hash);
        m_logger.warn("plexus: peer_session subscribe_unacknowledged");
        if(!m_session.status().is_complete())
            return;
        m_hooks.surface_subscribe_outcome(wire::subscribe_response{.topic_hash = entry.topic_hash, .status = wire::subscribe_status::unacknowledged});
        release();
    }

    // A topic unsubscribed meanwhile has no demand left to re-send and settles quietly.
    void settle(const unacked_subscribe &entry)
    {
        if(!m_retry.demanded(entry.topic_hash))
            return release();
        exhaust(entry);
    }

    void on_retry_due()
    {
        for(const auto &u : m_retry.take_due())
            if(!has_ended(m_lifecycle.state))
                settle(u);
        arm();
    }

    // The handshake owns the session timer until completion; the retry owns it after. A send that fails while the session
    // establishes can tear it down there, so a session may be complete with its waits already closing.
    void arm()
    {
        if(m_armed || m_lifecycle.waits.closing() || !m_retry.waiting() || !m_session.status().is_complete())
            return;
        m_armed = true;
        m_lifecycle.timer.arm(m_retry.next_wait(),
                              [this]
                              {
                                  m_armed = false;
                                  on_retry_due();
                              });
    }

    // A refusal attached nothing, so it carries no offer to answer.
    void note_offer(const wire::subscribe_response &resp)
    {
        if(!is_refusal(resp.status))
            m_messages.egress().note_companion(m_session.status().msg_peer(), resp.topic_hash, offer_event_of(resp.offer));
    }
};

}

#endif
