#ifndef HPP_GUARD_PLEXUS_IO_SESSION_BUILD_CONTEXT_H
#define HPP_GUARD_PLEXUS_IO_SESSION_BUILD_CONTEXT_H

#include "plexus/io/observer.h"
#include "plexus/io/message_info.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/security_seam.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/procedure_forwarder.h"
#include "plexus/io/subscribe_retry_options.h"

#include "plexus/policy.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/fail_closed.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_credentials.h"

#include "plexus/log/logger.h"

#include <span>
#include <chrono>
#include <cstdint>
#include <string_view>

namespace plexus::io {

template<typename Policy>
struct session_build_context
{
    using executor_type = typename Policy::executor_type;

    executor_type executor;
    handshake_fsm_config fsm_cfg;
    std::chrono::nanoseconds handshake_timeout;
    message_forwarder<Policy> &messages;
    procedure_forwarder<Policy> &procedures;
    reconnect_options redial;
    std::uint64_t redial_seed;
    log::logger &logger;
    plexus::detail::move_only_function<void(std::string_view, std::span<const std::byte>, const message_info &)> on_message;
    plexus::detail::move_only_function<void(std::string_view, const object_carrier &)> on_object;
    plexus::detail::move_only_function<void(const lifecycle_event &)> on_lifecycle;
    plexus::detail::move_only_function<void(const node_id &)> on_stamp_seen;
    // The node's own cooperative posture, stamped onto every heartbeat, and the inbound edge that
    // surfaces a peer's posture off its heartbeats. One knob (route_usage == never) drives the send bit.
    bool declines_relay = false;
    plexus::detail::move_only_function<void(const node_id &, bool)> on_decline_seen{};
    observer &session_observer;
    security_seam install_security;
    // Fail-closed: a security-engaged accept with no factory wired is refused, never fail-open.
    plexus::detail::move_only_function<bool(typename Policy::byte_channel_type &, const security_negotiation &)> install_security_factory;
    plexus::detail::move_only_function<void(const detail::drop_event &)> on_frame_dropped{};
    plexus::detail::move_only_function<void(const node_id &, std::string_view, std::string_view)> on_session_superseded{};
    subscribe_retry_options subscribe_retry{};
    plexus::detail::move_only_function<void(typename Policy::byte_channel_type &, const node_id &)> on_relabel{};
    const security::attach_credentials *credentials{nullptr};
    std::chrono::nanoseconds dial_timeout{};
};

template<typename Policy>
session_build_context<Policy> make_session_build_context(typename Policy::executor_type executor, const handshake_fsm_config &fsm_cfg, std::chrono::nanoseconds handshake_timeout,
                                                         message_forwarder<Policy> &messages, procedure_forwarder<Policy> &procedures, const reconnect_options &redial,
                                                         std::uint64_t redial_seed, log::logger &logger, bool declines_relay, observer &session_observer,
                                                         const subscribe_retry_options &subscribe_retry, std::chrono::nanoseconds dial_timeout)
{
    return {.executor                 = executor,
            .fsm_cfg                  = fsm_cfg,
            .handshake_timeout        = handshake_timeout,
            .messages                 = messages,
            .procedures               = procedures,
            .redial                   = redial,
            .redial_seed              = redial_seed,
            .logger                   = logger,
            .on_message               = {},
            .on_object                = {},
            .on_lifecycle             = {},
            .on_stamp_seen            = {},
            .declines_relay           = declines_relay,
            .session_observer         = session_observer,
            .install_security         = {},
            .install_security_factory = {},
            .subscribe_retry          = subscribe_retry,
            .dial_timeout             = dial_timeout};
}

namespace detail {

// Every session built after this carries the credentials, and the install closure reaches them on each accept, so
// they must outlive the engine. A channel that cannot engage gets no closure: only a self-securing one then accepts.
template<typename Policy>
void install_session_security(session_build_context<Policy> &build, const security::attach_credentials &creds)
{
    using channel_type     = typename Policy::byte_channel_type;
    build.install_security = creds.make_transcript();
    if(!build.install_security.engaged())
        plexus::detail::fail_closed("security credentials: a bundle with no transcript seam would leave every session unsealed");
    build.credentials = &creds;
    if constexpr(sealable_channel<channel_type>)
        build.install_security_factory = [&creds](channel_type &channel, const security_negotiation &negotiation)
        {
            security::session_keys keys;
            return creds.derive(negotiation, keys) && channel.engage(keys);
        };
}

}

}

#endif
