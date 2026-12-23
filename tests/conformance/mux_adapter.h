#ifndef HPP_GUARD_TESTS_CONFORMANCE_MUX_ADAPTER_H
#define HPP_GUARD_TESTS_CONFORMANCE_MUX_ADAPTER_H

#include "inproc_adapter.h"

#include "plexus/executor_verbs.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/intra_node_transport.h"
#include "plexus/io/multiplexing_transport.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include "plexus/testing/conformance_adapter.h"

#include <cstdint>
#include <utility>
#include <string_view>

namespace conformance_mux {

using clock_type    = conformance_inproc::clock_type;
using executor_type = plexus::inproc::inproc_executor<clock_type>;
using self_member   = plexus::io::intra_node_transport<plexus::executor_verbs<executor_type>>;

struct inproc_member : conformance_inproc::inproc_adapter::transport_type
{
    using conformance_inproc::inproc_adapter::transport_type::transport_type;
    using channel_type = conformance_inproc::inproc_adapter::channel_type;

    static constexpr plexus::io::transport_kind mux_tier = plexus::io::transport_kind::local;
};

struct mux_end
{
    using transport_type = plexus::io::multiplexing_transport<self_member, inproc_member>;

    self_member self;
    inproc_member network;
    transport_type mux;

    mux_end(executor_type &ex, plexus::inproc::inproc_bus<clock_type> &bus)
            : self(ex)
            , network(ex, bus)
            , mux([&ex](auto fn) { ex.post(std::move(fn)); }, self, network)
    {
    }
};

// Both members serve the in-process scheme and the intra-node one is first and preferred, so a served dial connects
// only if it is routed past it.
struct mux_adapter
{
    using channel_type   = plexus::io::polymorphic_byte_channel;
    using transport_type = mux_end::transport_type;

    static constexpr std::string_view name    = "mux";
    static constexpr std::int32_t pump_budget = 64;
    static constexpr plexus::testing::conformance_config config{.delivers_accepts = true, .refuses_unserved_scheme = true, .reports_listen_conflict = true};

    mux_adapter()
            : m_bus()
            , m_ex(m_bus)
            , m_dialer(m_ex, m_bus)
            , m_listener(m_ex, m_bus)
    {
        clock_type::reset();
    }

    mux_adapter(const mux_adapter &)            = delete;
    mux_adapter &operator=(const mux_adapter &) = delete;

    transport_type &listener() noexcept
    {
        return m_listener.mux;
    }

    transport_type &dialer() noexcept
    {
        return m_dialer.mux;
    }

    bool pump()
    {
        return m_ex.step();
    }

    plexus::io::endpoint served_endpoint() const
    {
        return {"inproc", "served"};
    }

    plexus::io::endpoint refused_endpoint() const
    {
        return {"inproc", "refused"};
    }

    plexus::io::endpoint pending_endpoint() const
    {
        return {"inproc", "pending"};
    }

    plexus::io::endpoint unserved_endpoint() const
    {
        return {"unserved", "nowhere"};
    }

    plexus::io::endpoint malformed_endpoint() const
    {
        return {"inproc", ""};
    }

private:
    plexus::inproc::inproc_bus<clock_type> m_bus;
    executor_type m_ex;
    mux_end m_dialer;
    mux_end m_listener;
};

static_assert(plexus::testing::conformance_adapter<mux_adapter>);

}

#endif
