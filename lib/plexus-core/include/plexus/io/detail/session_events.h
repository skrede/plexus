#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_EVENTS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_EVENTS_H

#include "plexus/io/detail/warn_line.h"
#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/session_hooks.h"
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

#include <string>
#include <cstdint>
#include <optional>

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
    session_events(session_type &session, session_hooks &hooks, session_lifecycle<Policy> &lifecycle, peer_context<Policy> &ctx, channel_type &channel, log::logger &logger)
            : m_logger(logger)
            , m_hooks(hooks)
            , m_channel(channel)
            , m_session(session)
            , m_ctx(ctx)
            , m_lifecycle(lifecycle)
            , m_malformed_warning(k_malformed_warning_interval)
    {
    }

    session_events(const session_events &)            = delete;
    session_events &operator=(const session_events &) = delete;

    void report_drop(drop_cause cause, std::uint64_t topic_hash = 0)
    {
        m_hooks.fire_frame_dropped([&] { return drop_event{cause, tier_of(m_channel.remote_endpoint().scheme), 0, topic_hash, m_ctx.peer_id, 1}; });
    }

    void report_malformed()
    {
        report_drop(drop_cause::malformed);
        m_malformed_warning.note(m_logger, "plexus: peer_session malformed_frame", clock_type::now());
    }

    void fire_lifecycle(lifecycle_edge edge, handshake_outcome reason = handshake_outcome::none)
    {
        m_hooks.fire_lifecycle([&] { return lifecycle_of(edge, reason); });
    }

    lifecycle_event disconnected_edge() const
    {
        return lifecycle_of(lifecycle_edge::disconnected, handshake_outcome::none);
    }

    void fire_lifecycle(const lifecycle_event &edge)
    {
        m_hooks.fire_lifecycle([&edge]() -> const lifecycle_event & { return edge; });
    }

    void fire_security(security_kind kind, security_cause cause = security_cause::none)
    {
        m_hooks.fire_security(security_event{kind, m_ctx.peer_id, cause});
    }

private:
    log::logger &m_logger;
    session_hooks &m_hooks;
    channel_type &m_channel;
    session_type &m_session;
    peer_context<Policy> &m_ctx;
    session_lifecycle<Policy> &m_lifecycle;
    rate_limited_warning<clock_type> m_malformed_warning;

    // An accepted session's slot key is provisional until its identity is proven, so its rejected edge names the
    // identity the handshake recorded instead, which is node_id{} for every refusal before completion.
    lifecycle_event lifecycle_of(lifecycle_edge edge, handshake_outcome reason) const
    {
        const disconnect_cause cause = edge == lifecycle_edge::disconnected ? m_lifecycle.disconnect_cause : disconnect_cause::unspecified;
        const auto error             = cause == disconnect_cause::transport_error ? m_lifecycle.transport_error : std::nullopt;
        if(edge != lifecycle_edge::rejected || m_session.handshake(engine_internal_t{}).kind(engine_internal_t{}) == peer_kind::dialed)
            return lifecycle_event{edge, m_ctx.peer_id, m_ctx.node_name, m_session.handshake(engine_internal_t{}).kind(engine_internal_t{}), reason, cause, error};
        const node_id &proven = m_session.status().peer_identity();
        return lifecycle_event{edge, proven, proven == node_id{} ? std::string{} : node_name_of(proven), peer_kind::accepted, reason, cause, error};
    }
};

}

#endif
