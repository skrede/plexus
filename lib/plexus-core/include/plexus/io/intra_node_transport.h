#ifndef HPP_GUARD_PLEXUS_IO_INTRA_NODE_TRANSPORT_H
#define HPP_GUARD_PLEXUS_IO_INTRA_NODE_TRANSPORT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/process_loopback_channel.h"

#include "plexus/io/detail/transport_sinks.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <span>
#include <array>
#include <utility>
#include <string_view>

namespace plexus::io {

// The top-tier carrier in the locality-priority selection: a node's OWN subscribers. It satisfies
// both transport_backend (single-transport, the pure zero-erasure case) and mux_member (composed
// with a network transport). Every backend verb but close is INERT: the self-channel is pre-connected and
// attached via the forwarder's attach_local, never dialed or accepted — so listen/dial/accept
// completions never fire. mux_tier is `local` (the routing axis has no `process`); the channel's
// scheme "inproc" carries the delivery-tier classification (process) the forwarder fast-paths on.
template<typename Policy>
class intra_node_transport : protected detail::transport_sinks<process_loopback_channel<Policy>>
{
    using sinks_type = detail::transport_sinks<process_loopback_channel<Policy>>;

public:
    using channel_type = process_loopback_channel<Policy>;

    static constexpr std::array<std::string_view, 1> k_schemes{"inproc"};
    static constexpr std::span<const std::string_view> mux_schemes{k_schemes};
    static constexpr transport_kind mux_tier = transport_kind::local;

    // Ranks the intra-node member first within the mux local tier (read by member_prefers_local_fast).
    // "inproc" collides with no other member's scheme, so this flag plus the pack-order convention is
    // the whole of the locality-priority ranking — no selector sub-ordering hook is required.
    static constexpr bool mux_prefers_local_fast = true;

    // The multiplexer keeps this member out of dial, listen and cancel routing, because it serves no peer.
    static constexpr bool mux_dialable = false;

    explicit intra_node_transport(typename Policy::executor_type executor)
            : sinks_type([this](plexus::detail::move_only_function<void()> fn) { Policy::post(m_executor, std::move(fn)); })
            , m_executor(executor)
    {
    }

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    listen_result listen(const endpoint &)
    {
        return plexus::detail::unexpected(io_error::unsupported);
    }

    void dial(const endpoint &, dial_token = {})
    {
    }

    void cancel_dial(const endpoint &, dial_token = {})
    {
    }

    void set_accept_config(const accept_config &)
    {
    }

    void close()
    {
        this->notify_closed();
    }

private:
    typename Policy::executor_type m_executor;
};

}

#endif
