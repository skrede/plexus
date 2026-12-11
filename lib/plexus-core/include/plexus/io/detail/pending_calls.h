#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PENDING_CALLS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PENDING_CALLS_H

#include "plexus/io/detail/call_table.h"
#include "plexus/io/detail/reply_path.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/rpc_observation.h"

#include "plexus/io/node_name.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/node_id.h"

#include "plexus/log/logger.h"

#include "plexus/wire/rpc_frame.h"
#include "plexus/wire/rpc_status.h"
#include "plexus/wire/topic_hash.h"

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io::detail {

// Direct and forwarded calls are tracked in separate tables under one per-peer bound, so an over-capacity call fails
// fast and a direct response never reaches a forwarded entry. Each call arms a deadline that fires rpc_status::timeout
// unless a matched response, detach_all or close cancels it first; an unmatched response is dropped as an orphan.
template<typename Policy>
class pending_calls
{
    using channel_type  = typename Policy::byte_channel_type;
    using executor_type = typename Policy::executor_type;
    using timer_type    = typename Policy::timer_type;
    using table_type    = call_table<timer_type>;
    using pending_rpc   = typename table_type::entry;
    using peer          = typename subscription_endpoint<channel_type>::peer;

public:
    using on_response_fn = typename table_type::on_response_fn;

    pending_calls(executor_type executor, std::chrono::nanoseconds default_deadline, std::size_t max_outstanding, log::logger &logger, reply_path<channel_type> &reply,
                  rpc_observation &observation)
            : m_ops()
            , m_logger(logger)
            , m_executor(executor)
            , m_outstanding()
            , m_observation(observation)
            , m_max_outstanding(max_outstanding)
            , m_reply(reply)
            , m_forwarded_outstanding()
            , m_next_correlation_id{1}
            , m_req_scratch()
            , m_default_deadline(default_deadline)
    {
    }

    pending_calls(const pending_calls &)            = delete;
    pending_calls &operator=(const pending_calls &) = delete;

    void call(const peer &p, std::string_view fqn, std::span<const std::byte> param, on_response_fn on_response, std::optional<std::chrono::nanoseconds> deadline,
              std::uint64_t session_id)
    {
        if(m_ops.closing())
            return on_response(wire::rpc_status::canceled, {});
        if(at_capacity(p.node_name))
            return on_response(wire::rpc_status::error, {});
        auto &per_peer = m_outstanding.of(p.node_name);

        std::uint64_t corr_id = m_next_correlation_id++;
        wire::encode_rpc_request_into(m_req_scratch, m_reply.header(wire::endpoint_source_type::caller, wire::fqn_topic_hash(fqn), corr_id), param);
        m_reply.send_data(p.channel, wire::msg_type::rpc_request, m_req_scratch, session_id);
        m_observation.emit_rpc_call(fqn, corr_id);

        auto [it, _] = per_peer.emplace(corr_id, pending_rpc{std::string{fqn}, std::move(on_response), std::make_unique<timer_type>(m_executor)});
        m_outstanding.arm(m_ops, p.node_name, corr_id, *it->second.timer, deadline.value_or(m_default_deadline));
    }

    // With no direct session to the responder the request leaves through the engine's route seam. The entry keys on the
    // responder's identity, not the via, so a reply re-resolved through a different relay still matches. An unroutable
    // request still arms the deadline, so the caller fails with rpc_status::timeout, never a manufactured route.
    void forward_call(const node_id &destination, std::string_view fqn, std::span<const std::byte> param, on_response_fn on_response, std::optional<std::chrono::nanoseconds> deadline)
    {
        if(m_ops.closing())
            return on_response(wire::rpc_status::canceled, {});
        const std::string key = node_name_of(destination);
        if(at_capacity(key))
            return on_response(wire::rpc_status::error, {});
        auto &per_peer = m_forwarded_outstanding.of(key);

        std::uint64_t corr_id = m_next_correlation_id++;
        wire::encode_rpc_request_into(m_req_scratch, m_reply.header(wire::endpoint_source_type::caller, wire::fqn_topic_hash(fqn), corr_id), param);
        m_reply.forward(destination, wire::msg_type::rpc_request, m_req_scratch);
        m_observation.emit_rpc_call(fqn, corr_id);

        auto [it, _] = per_peer.emplace(corr_id, pending_rpc{std::string{fqn}, std::move(on_response), std::make_unique<timer_type>(m_executor)});
        m_forwarded_outstanding.arm(m_ops, key, corr_id, *it->second.timer, deadline.value_or(m_default_deadline));
    }

    bool deliver_response(const std::string &node_name, std::span<const std::byte> inner)
    {
        return deliver(m_outstanding, node_name, inner);
    }

    bool deliver_forwarded_response(const node_id &origin, std::span<const std::byte> inner)
    {
        return deliver(m_forwarded_outstanding, node_name_of(origin), inner);
    }

    void detach_all(const std::string &node_name)
    {
        auto direct    = m_outstanding.take_peer(node_name);
        auto forwarded = m_forwarded_outstanding.take_peer(node_name);
        table_type::fail(direct, wire::rpc_status::peer_disconnected);
        table_type::fail(forwarded, wire::rpc_status::peer_disconnected);
    }

    // The count closes after every timer was canceled and before any call completes, so a call a completion issues
    // completes at once with canceled instead of arming a wait.
    void close()
    {
        if(m_ops.closing())
            return;
        auto direct       = std::exchange(m_outstanding, {});
        auto forwarded    = std::exchange(m_forwarded_outstanding, {});
        const auto cancel = [](auto &pending) { pending.timer->cancel(); };
        direct.for_each(cancel);
        forwarded.for_each(cancel);
        m_ops.close();
        const auto complete = [](auto &pending) { pending.on_response(wire::rpc_status::canceled, {}); };
        direct.for_each(complete);
        forwarded.for_each(complete);
    }

    pending_ops &pending() noexcept
    {
        return m_ops;
    }

    std::size_t outstanding() const noexcept
    {
        return m_outstanding.count() + m_forwarded_outstanding.count();
    }

private:
    pending_ops m_ops;
    log::logger &m_logger;
    executor_type m_executor;
    table_type m_outstanding;
    rpc_observation &m_observation;
    std::size_t m_max_outstanding;
    reply_path<channel_type> &m_reply;
    table_type m_forwarded_outstanding;
    std::uint64_t m_next_correlation_id;
    std::vector<std::byte> m_req_scratch;
    std::chrono::nanoseconds m_default_deadline;

    bool at_capacity(const std::string &node_name) const noexcept
    {
        return m_outstanding.count(node_name) + m_forwarded_outstanding.count(node_name) >= m_max_outstanding;
    }

    bool deliver(table_type &table, const std::string &node_name, std::span<const std::byte> inner)
    {
        auto decoded = wire::decode_rpc_response(inner);
        if(!decoded)
            return false;

        auto pending = table.take(node_name, decoded->header.correlation_id);
        if(!pending)
        {
            m_logger.warn("plexus: forwarder rpc_response_orphan");
            return true;
        }
        pending->timer->cancel();
        m_observation.emit_rpc_reply(pending->fqn, decoded->header.correlation_id, decoded->status);
        pending->on_response(decoded->status, decoded->return_data);
        return true;
    }
};

}

#endif
