#ifndef HPP_GUARD_PLEXUS_IO_PROCEDURE_FORWARDER_H
#define HPP_GUARD_PLEXUS_IO_PROCEDURE_FORWARDER_H

#include "plexus/io/observation_events.h"
#include "plexus/io/subscriber_registry.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "plexus/io/detail/reply_path.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/pending_calls.h"
#include "plexus/io/detail/rpc_observation.h"
#include "plexus/io/detail/provider_registry.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/rpc_status.h"
#include "plexus/wire/topic_hash.h"

#include <span>
#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io {

// The req/res sibling of message_forwarder: it correlates opaque-byte requests to responses by correlation_id. It owns
// no frame_header.type switch; the frame_router owns it and hands each deliver verb the inner header-off payload.
template<typename Policy>
    requires plexus::Policy<Policy>
class procedure_forwarder
{
public:
    using channel_type  = typename Policy::byte_channel_type;
    using executor_type = typename Policy::executor_type;
    using timer_type    = typename Policy::timer_type;
    using endpoint_type = subscription_endpoint<channel_type>;
    using peer          = typename endpoint_type::peer;

    using reply_fn = plexus::detail::move_only_function<void(wire::rpc_status, std::span<const std::byte>)>;

    using handler_fn = plexus::detail::move_only_function<void(std::span<const std::byte> param, reply_fn &)>;

    using on_response_fn = plexus::detail::move_only_function<void(wire::rpc_status, std::span<const std::byte>)>;

    using forward_rpc_fn = plexus::detail::move_only_function<bool(const node_id &destination, std::span<const std::byte> inner_frame)>;

    static constexpr std::size_t k_default_max_outstanding = 1024;

    procedure_forwarder(executor_type executor, std::chrono::nanoseconds default_deadline, log::logger &logger, std::size_t max_outstanding = k_default_max_outstanding)
            : m_endpoint()
            , m_observation()
            , m_reply(m_endpoint)
            , m_pending(executor, default_deadline, max_outstanding, logger, m_reply, m_observation)
            , m_providers(m_reply, m_observation, m_endpoint)
    {
    }

    void on_rpc_call(plexus::detail::move_only_function<void(std::string_view, const rpc_view &)> hook)
    {
        m_observation.on_rpc_call(std::move(hook));
    }

    void on_rpc_serve(plexus::detail::move_only_function<void(std::string_view, const rpc_view &)> hook)
    {
        m_observation.on_rpc_serve(std::move(hook));
    }

    void on_rpc_reply(plexus::detail::move_only_function<void(std::string_view, const rpc_reply_view &)> hook)
    {
        m_observation.on_rpc_reply(std::move(hook));
    }

    void on_forward_rpc(forward_rpc_fn cb)
    {
        m_reply.on_forward_rpc(std::move(cb));
    }

    void serve(std::string_view fqn, handler_fn handler)
    {
        m_providers.serve(fqn, std::move(handler));
    }

    void retire(std::string_view fqn)
    {
        m_providers.retire(fqn);
    }

    void call(const peer &p, std::string_view fqn, std::span<const std::byte> param, on_response_fn on_response, std::optional<std::chrono::nanoseconds> deadline = std::nullopt,
              std::uint64_t session_id = 0)
    {
        m_pending.call(p, fqn, param, std::move(on_response), deadline, session_id);
    }

    void forward_call(const node_id &destination, std::string_view fqn, std::span<const std::byte> param, on_response_fn on_response,
                      std::optional<std::chrono::nanoseconds> deadline = std::nullopt)
    {
        m_pending.forward_call(destination, fqn, param, std::move(on_response), deadline);
    }

    // Per-(peer, fqn) set gate: only the attach that inserts the pair emits a subscribe. A call() needs no prior attach.
    bool attach(const peer &p, std::string_view fqn)
    {
        if(!m_endpoint.subscribe_gate(p.node_name, fqn))
            return false;
        auto hash = wire::fqn_topic_hash(fqn);
        m_endpoint.registry().note_topic(hash, fqn);
        m_endpoint.send_subscribe(p.channel, {.fqn = std::string{fqn}, .type_name = {}, .topic_hash = hash, .type_hash = 0, .source = wire::endpoint_source_type::caller});
        return true;
    }

    // The peer's subscription, counted apart from attach's: on 0->1 it answers with a subscribe_response.
    bool attach_for_fanout(const peer &p, std::string_view fqn)
    {
        if(!m_endpoint.admit_gate(p.node_name, fqn))
            return false;
        auto hash = wire::fqn_topic_hash(fqn);
        m_endpoint.registry().add_subscriber(hash, fqn, p.channel, p.node_name);
        auto resp = wire::encode_subscribe_response({.topic_hash = hash, .status = wire::subscribe_status::subscribed});
        m_endpoint.send_control(p.channel, wire::msg_type::subscribe_response, resp);
        return true;
    }

    // Per-(peer, fqn) set gate: only the detach that erases the pair emits an unsubscribe.
    bool detach(const peer &p, std::string_view fqn)
    {
        if(!m_endpoint.unsubscribe_gate(p.node_name, fqn))
            return false;
        auto req = wire::encode_unsubscribe_request({.topic_hash = wire::fqn_topic_hash(fqn)});
        m_endpoint.send_control(p.channel, wire::msg_type::unsubscribe, req);
        return true;
    }

    void detach_all(const peer &p)
    {
        m_reply.forget(p.channel);
        m_endpoint.remove_peer(p);
        m_pending.detach_all(p.node_name);
    }

    bool deliver_request(const peer &p, std::span<const std::byte> inner, std::uint64_t session_id = 0, const node_id *reply_origin = nullptr)
    {
        return m_providers.dispatch(p, inner, session_id, reply_origin);
    }

    bool deliver_response(const peer &p, std::span<const std::byte> inner)
    {
        return m_pending.deliver_response(p.node_name, inner);
    }

    // Keyed by the responder origin the envelope carries, not the arrival via, matching forward_call's entry.
    bool deliver_forwarded_response(const node_id &origin, std::span<const std::byte> inner)
    {
        return m_pending.deliver_forwarded_response(origin, inner);
    }

    // Every pending call completes once with canceled, and so does every later call; pending() settles once the canceled
    // deadline waits have completed.
    void close()
    {
        m_pending.close();
    }

    io::detail::pending_ops &pending() noexcept
    {
        return m_pending.pending();
    }

    // A relay that only re-forwards holds no pending call, so this stays zero on the relay reply path.
    std::size_t outstanding() const noexcept
    {
        return m_pending.outstanding();
    }

private:
    endpoint_type m_endpoint;
    detail::rpc_observation m_observation;
    detail::reply_path<channel_type> m_reply;
    detail::pending_calls<Policy> m_pending;
    detail::provider_registry<channel_type> m_providers;
};

}

#endif
