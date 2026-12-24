#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_SESSIONS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_SESSIONS_H

#include "plexus/io/detail/observation_sinks.h"

#include "plexus/io/message_info.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/procedure_forwarder.h"
#include "plexus/io/peer_session_registry.h"
#include "plexus/io/session_build_context.h"
#include "plexus/io/subscribe_retry_options.h"

#include "plexus/io/security/attach_credentials.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/fail_closed.h"

#include "plexus/log/logger.h"

#include <span>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class engine_sessions
{
public:
    using registry_type  = peer_session_registry<Policy, Transport, Clock>;
    using directory_type = typename registry_type::directory_type;
    using session_type   = typename registry_type::session_type;

    template<typename Observation>
    engine_sessions(Transport &transport, typename Policy::executor_type executor, const handshake_fsm_config &fsm_cfg, std::chrono::nanoseconds handshake_timeout,
                    message_forwarder<Policy> &messages, procedure_forwarder<Policy> &procedures, const reconnect_options &redial, std::uint64_t redial_seed, log::logger &logger,
                    bool declines_relay, const subscribe_retry_options &subscribe_retry, std::chrono::nanoseconds dial_timeout, Observation &observation)
            : m_build(make_session_build_context(executor, fsm_cfg, handshake_timeout, messages, procedures, redial, redial_seed, logger, declines_relay,
                                                 observation.fanout().security_observer(), subscribe_retry, dial_timeout))
            , m_sinks(observation.fanout(), observation.capture(), m_build)
            , m_registry(transport, m_build)
    {
    }

    engine_sessions(const engine_sessions &)            = delete;
    engine_sessions &operator=(const engine_sessions &) = delete;

    // A slot builds and redials its sessions from the build context, so credentials arriving after one exists would leave
    // its sessions on a different posture. The credentials must outlive the engine.
    void set_security(const security::attach_credentials &creds)
    {
        if(m_registry.slot_count() != 0)
            plexus::detail::fail_closed("routing_engine: security credentials must be set before the first peer slot");
        install_session_security(m_build, creds);
    }

    // Every heartbeat stamps the posture: the connected sessions take it now, the sessions built later from the context.
    void set_declines_relay(bool declines)
    {
        m_build.declines_relay = declines;
        m_registry.for_each_connected([declines](const node_id &, session_type &s) { s.sender().set_declines_relay(declines); });
    }

    void on_message_route(plexus::detail::move_only_function<void(std::string_view, std::span<const std::byte>, const message_info &)> route)
    {
        m_build.on_message = std::move(route);
    }

    void on_object_route(plexus::detail::move_only_function<void(std::string_view, const object_carrier &)> route)
    {
        m_build.on_object = std::move(route);
    }

    session_build_context<Policy> &build() noexcept
    {
        return m_build;
    }

    const session_build_context<Policy> &build() const noexcept
    {
        return m_build;
    }

    observation_sinks<Policy> &sinks() noexcept
    {
        return m_sinks;
    }

    registry_type &registry() noexcept
    {
        return m_registry;
    }

    const registry_type &registry() const noexcept
    {
        return m_registry;
    }

    directory_type &directory() noexcept
    {
        return m_registry.directory();
    }

    const directory_type &directory() const noexcept
    {
        return m_registry.directory();
    }

private:
    session_build_context<Policy> m_build;
    observation_sinks<Policy> m_sinks;
    registry_type m_registry;
};

}

#endif
