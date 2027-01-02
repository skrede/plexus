#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_REPLY_PATH_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_REPLY_PATH_H

#include "plexus/io/subscription_endpoint.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/rpc_frame.h"
#include "plexus/wire/rpc_status.h"
#include "plexus/wire/frame_codec.h"

#include <span>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <unordered_map>

namespace plexus::io::detail {

template<typename Channel>
class reply_path
{
public:
    using reply_fn       = plexus::detail::move_only_function<void(wire::rpc_status, std::span<const std::byte>)>;
    using forward_rpc_fn = plexus::detail::move_only_function<bool(const node_id &destination, std::span<const std::byte> inner_frame)>;

    // Bound per request and captured by value into the reply closure, so a handler that defers its reply still routes
    // it to its own requester. The channel is used only while the requester is known: it may be gone by then.
    struct reply_context
    {
        Channel *channel;
        std::uint64_t requester;
        wire::bidirectional_header req_hdr;
        std::uint64_t session_id;
        bool forwarded;
        node_id origin;
    };

    explicit reply_path(subscription_endpoint<Channel> &endpoint)
            : m_bound_reply()
            , m_forward_rpc_cb()
            , m_resp_scratch()
            , m_frame_scratch()
            , m_next_requester(0)
            , m_endpoint(endpoint)
            , m_requesters()
    {
    }

    reply_path(const reply_path &)            = delete;
    reply_path &operator=(const reply_path &) = delete;

    // The engine route-selects over the destination's candidates per frame. Absent (a bare forwarder), a forwarded call
    // or reply cannot leave and the call's deadline fires the timeout.
    void on_forward_rpc(forward_rpc_fn cb)
    {
        m_forward_rpc_cb = std::move(cb);
    }

    // correlation_id alone matches a response to its request; the type-tag words carry no matching authority (matching is
    // subscribe-time discovery), so they are written 0.
    wire::bidirectional_header header(wire::endpoint_source_type source, std::uint64_t topic_hash, std::uint64_t corr_id)
    {
        return wire::bidirectional_header{
                .source = source, .sequence = m_endpoint.next_sequence(), .topic_hash = topic_hash, .type_hash_1 = 0, .type_hash_2 = 0, .correlation_id = corr_id};
    }

    // The session_id epoch is per peer and passed per send, since one forwarder serves many peers; 0 is the
    // unestablished sentinel.
    void send_data(Channel &channel, wire::msg_type type, std::span<const std::byte> inner, std::uint64_t session_id)
    {
        stage(type, inner, session_id);
        lend_frame([&](std::span<const std::byte> frame) { channel.send(frame); });
    }

    // Framed with session_id 0, which the destination's staleness gate admits regardless of its latched epoch, as on the
    // forwarded data leg.
    void forward(const node_id &destination, wire::msg_type type, std::span<const std::byte> inner)
    {
        stage(type, inner, 0);
        if(m_forward_rpc_cb)
            lend_frame([&](std::span<const std::byte> frame) { m_forward_rpc_cb(destination, frame); });
    }

    // The number of the peer behind this channel, new for each one: a later channel may have the address of an earlier.
    std::uint64_t requester_of(Channel &channel)
    {
        const auto [it, added] = m_requesters.try_emplace(&channel, m_next_requester);
        if(added)
            ++m_next_requester;
        return it->second;
    }

    // No reply still to come from a handler goes out on this channel.
    void forget(Channel &channel)
    {
        m_requesters.erase(&channel);
    }

    // The closure fits the function's inline buffer, so a synchronous reply allocates nothing, and a handler that moves
    // the reply out carries its own requester with it.
    reply_fn &bind_reply(const reply_context &ctx)
    {
        m_bound_reply = [this, ctx](wire::rpc_status status, std::span<const std::byte> return_data) { emit_reply(ctx, status, return_data); };
        return m_bound_reply;
    }

    // A relay holds no correlation, so a reply to a forwarded request is addressed to the requester origin and
    // re-resolved at each hop; a reply to a direct request rides back on the arrival channel, and is dropped once the
    // requester is gone.
    void emit_reply(const reply_context &ctx, wire::rpc_status status, std::span<const std::byte> return_data)
    {
        const bool forwards = ctx.forwarded && m_forward_rpc_cb;
        if(!forwards && !is_known(ctx))
            return;
        wire::encode_rpc_response_into(m_resp_scratch, header(wire::endpoint_source_type::procedure, ctx.req_hdr.topic_hash, ctx.req_hdr.correlation_id), status, return_data);
        if(forwards)
            return forward(ctx.origin, wire::msg_type::rpc_response, m_resp_scratch);
        send_data(*ctx.channel, wire::msg_type::rpc_response, m_resp_scratch, ctx.session_id);
    }

private:
    reply_fn m_bound_reply;
    forward_rpc_fn m_forward_rpc_cb;
    std::vector<std::byte> m_resp_scratch;
    std::vector<std::byte> m_frame_scratch;
    std::uint64_t m_next_requester;
    subscription_endpoint<Channel> &m_endpoint;
    std::unordered_map<const Channel *, std::uint64_t> m_requesters;

    bool is_known(const reply_context &ctx) const
    {
        const auto it = m_requesters.find(ctx.channel);
        return it != m_requesters.end() && it->second == ctx.requester;
    }

    void stage(wire::msg_type type, std::span<const std::byte> inner, std::uint64_t session_id)
    {
        wire::frame_header fhdr{.type = type, .flags = 0, .session_id = session_id, .timestamp_ns = wire::now_timestamp_ns(), .payload_len = inner.size()};
        wire::encode_frame_into(m_frame_scratch, fhdr, inner);
    }

    // A channel splits a large frame, and a datagram refused on the way may make the application call again, which stages
    // its own frame. So the lent frame is no member until the send is through.
    template<typename Send>
    void lend_frame(Send send)
    {
        std::vector<std::byte> frame = std::exchange(m_frame_scratch, {});
        send(frame);
        m_frame_scratch = std::move(frame);
    }
};

}

#endif
