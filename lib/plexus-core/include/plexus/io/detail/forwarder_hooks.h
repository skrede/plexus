#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_FORWARDER_HOOKS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_FORWARDER_HOOKS_H

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "plexus/graph/topic_record.h"

#include "plexus/wire/peer_report.h"
#include "plexus/wire/shared_bytes.h"
#include "plexus/wire/topic_declaration.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace plexus::io::detail {

template<typename Channel>
class forwarder_hooks
{
public:
    forwarder_hooks()
            : m_on_topic_edge_cb()
            , m_on_declaration_cb()
            , m_on_peer_report_cb()
            , m_on_originate_cb()
            , m_on_forward_rpc_cb()
            , m_on_forward_refan_cb()
    {
    }

    forwarder_hooks(const forwarder_hooks &)            = delete;
    forwarder_hooks &operator=(const forwarder_hooks &) = delete;

    // Only a relay installs it, so a non-relay node's forwarded receive stays a pure local delivery.
    void on_forward_refan(
            plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::uint8_t, std::span<const std::byte>, const Channel *, const wire::shared_bytes *)> hook)
    {
        m_on_forward_refan_cb = std::move(hook);
    }

    bool wants_refan() const noexcept
    {
        return static_cast<bool>(m_on_forward_refan_cb);
    }

    void refan_forwarded(std::uint64_t hash, const node_id &origin, std::uint8_t hop, std::span<const std::byte> inner, const Channel *arrival, const wire::shared_bytes *owner)
    {
        if(m_on_forward_refan_cb)
            m_on_forward_refan_cb(hash, origin, hop, inner, arrival, owner);
    }

    // Only a relay installs it: a directly attached publisher's publish is re-originated as a forwarded envelope,
    // the pub/sub analog of the call to forward_call fallback.
    void on_originate(plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::span<const std::byte>, const Channel *)> hook)
    {
        m_on_originate_cb = std::move(hook);
    }

    void originate_forwarded(std::uint64_t hash, const node_id &origin, std::span<const std::byte> header_on_inner, const Channel *arrival)
    {
        if(m_on_originate_cb)
            m_on_originate_cb(hash, origin, header_on_inner, arrival);
    }

    // Every engine installs it, since a request/response leg is not gated on the relay profile; the engine re-resolves
    // the destination per frame and holds no per-correlation state.
    void on_forward_rpc(plexus::detail::move_only_function<bool(const node_id &, const node_id &, std::uint8_t, std::span<const std::byte>)> hook)
    {
        m_on_forward_rpc_cb = std::move(hook);
    }

    bool forward_rpc_installed() const noexcept
    {
        return static_cast<bool>(m_on_forward_rpc_cb);
    }

    bool forward_rpc(const node_id &origin, const node_id &destination, std::uint8_t hop, std::span<const std::byte> inner_frame)
    {
        return m_on_forward_rpc_cb && m_on_forward_rpc_cb(origin, destination, hop, inner_frame);
    }

    // The edge borrows the decoded frame, which the transport recycles once the fold returns, so the sink copies
    // anything it keeps.
    void on_topic_edge(plexus::detail::move_only_function<void(const graph::topic_edge &)> hook)
    {
        m_on_topic_edge_cb = std::move(hook);
    }

    void note_topic_edge(const graph::topic_edge &edge)
    {
        if(m_on_topic_edge_cb)
            m_on_topic_edge_cb(edge);
    }

    // A relay's re-announcement of a third-party origin. The report borrows the decoded frame, so the sink copies only
    // what the owning route table keeps.
    void on_peer_report(plexus::detail::move_only_function<void(const node_id &, const wire::peer_report &)> hook)
    {
        m_on_peer_report_cb = std::move(hook);
    }

    void note_peer_report(const node_id &reporter, const wire::peer_report &pr)
    {
        if(m_on_peer_report_cb)
            m_on_peer_report_cb(reporter, pr);
    }

    void on_declaration(plexus::detail::move_only_function<void(const wire::topic_declaration &)> hook)
    {
        m_on_declaration_cb = std::move(hook);
    }

    void announce_declaration(const wire::topic_declaration &td)
    {
        if(m_on_declaration_cb)
            m_on_declaration_cb(td);
    }

private:
    plexus::detail::move_only_function<void(const graph::topic_edge &)> m_on_topic_edge_cb;
    plexus::detail::move_only_function<void(const wire::topic_declaration &)> m_on_declaration_cb;
    plexus::detail::move_only_function<void(const node_id &, const wire::peer_report &)> m_on_peer_report_cb;
    plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::span<const std::byte>, const Channel *)> m_on_originate_cb;
    plexus::detail::move_only_function<bool(const node_id &, const node_id &, std::uint8_t, std::span<const std::byte>)> m_on_forward_rpc_cb;
    plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::uint8_t, std::span<const std::byte>, const Channel *, const wire::shared_bytes *)>
            m_on_forward_refan_cb;
};

}

#endif
