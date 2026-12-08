#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_EVENTS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_EVENTS_H

#include "plexus/io/detail/warn_line.h"
#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/session_lifecycle.h"

#include "plexus/io/locality.h"
#include "plexus/io/node_name.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/log/logger.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include <string>
#include <cstdint>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class session_events
{
    using session_type = peer_session<Policy>;
    using channel_type = typename Policy::byte_channel_type;
    using clock_type   = typename session_lifecycle<Policy>::clock_type;

public:
    session_events(session_type &session, session_lifecycle<Policy> &lifecycle, peer_context<Policy> &ctx, channel_type &channel, log::logger &logger,
                   plexus::detail::move_only_function<void(const drop_event &)> &on_frame_dropped, plexus::detail::move_only_function<void(const lifecycle_event &)> &on_lifecycle,
                   plexus::detail::move_only_function<void(const security_event &)> &on_security)
            : m_logger(logger)
            , m_channel(channel)
            , m_session(session)
            , m_ctx(ctx)
            , m_lifecycle(lifecycle)
            , m_malformed_warning(k_malformed_warning_interval)
            , m_on_security_cb(on_security)
            , m_on_frame_dropped_cb(on_frame_dropped)
            , m_on_lifecycle_cb(on_lifecycle)
    {
    }

    session_events(const session_events &)            = delete;
    session_events &operator=(const session_events &) = delete;

    void report_drop(drop_cause cause, std::uint64_t topic_hash = 0)
    {
        if(m_on_frame_dropped_cb)
            m_on_frame_dropped_cb(drop_event{cause, tier_of(m_channel.remote_endpoint().scheme), 0, topic_hash, m_ctx.peer_id, 1});
    }

    void report_malformed()
    {
        report_drop(drop_cause::malformed);
        m_malformed_warning.note(m_logger, "plexus: peer_session malformed_frame", clock_type::now());
    }

    // An accepted session's slot key is provisional until its identity is proven, so its rejected edge names the
    // identity the handshake recorded instead, which is node_id{} for every refusal before completion.
    void fire_lifecycle(lifecycle_edge edge, handshake_outcome reason = handshake_outcome::none)
    {
        if(!m_on_lifecycle_cb)
            return;
        const disconnect_cause cause = edge == lifecycle_edge::disconnected ? m_lifecycle.disconnect_cause : disconnect_cause::unspecified;
        if(edge != lifecycle_edge::rejected || m_session.kind(engine_internal_t{}) == peer_kind::dialed)
            return m_on_lifecycle_cb(lifecycle_event{edge, m_ctx.peer_id, m_ctx.node_name, m_session.kind(engine_internal_t{}), reason, cause});
        const node_id &proven = m_session.peer_identity();
        m_on_lifecycle_cb(lifecycle_event{edge, proven, proven == node_id{} ? std::string{} : node_name_of(proven), peer_kind::accepted, reason, cause});
    }

    void fire_security(security_kind kind, security_cause cause = security_cause::none)
    {
        if(!m_on_security_cb)
            return;
        m_on_security_cb(security_event{kind, m_ctx.peer_id, cause});
    }

private:
    log::logger &m_logger;
    channel_type &m_channel;
    session_type &m_session;
    peer_context<Policy> &m_ctx;
    session_lifecycle<Policy> &m_lifecycle;
    rate_limited_warning<clock_type> m_malformed_warning;
    plexus::detail::move_only_function<void(const security_event &)> &m_on_security_cb;
    plexus::detail::move_only_function<void(const drop_event &)> &m_on_frame_dropped_cb;
    plexus::detail::move_only_function<void(const lifecycle_event &)> &m_on_lifecycle_cb;
};

}

#endif
