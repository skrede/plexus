#ifndef HPP_GUARD_TESTS_CONFORMANCE_MODEL_ADAPTER_H
#define HPP_GUARD_TESTS_CONFORMANCE_MODEL_ADAPTER_H

#include "model_transport.h"

#include "plexus/io/endpoint.h"

#include "plexus/testing/test_clock.h"
#include "plexus/testing/conformance_adapter.h"

#include <string>
#include <cstdint>
#include <string_view>

namespace conformance_model {

template<model_flaw Flaw>
class model_adapter
{
public:
    using channel_type   = model_channel;
    using transport_type = model_transport<Flaw>;

    static constexpr std::string_view name    = model_name(Flaw);
    static constexpr std::int32_t pump_budget = 64;
    static constexpr plexus::testing::conformance_config config{
            .holds_pending_dial = true, .delivers_accepts = true, .refuses_unserved_scheme = true, .reports_listen_conflict = true, .parses_addresses = true};

    model_adapter()
            : m_bus()
            , m_ex(m_bus)
            , m_dialer(m_ex, m_bus)
            , m_listener(m_ex, m_bus)
    {
        plexus::testing::test_clock::reset();
    }

    model_adapter(const model_adapter &)            = delete;
    model_adapter &operator=(const model_adapter &) = delete;

    transport_type &listener() noexcept
    {
        return m_listener;
    }

    transport_type &dialer() noexcept
    {
        return m_dialer;
    }

    bool pump()
    {
        return m_ex.step();
    }

    plexus::io::endpoint served_endpoint() const
    {
        return {std::string(model_scheme), "served"};
    }

    plexus::io::endpoint refused_endpoint() const
    {
        return {std::string(model_scheme), "refused"};
    }

    plexus::io::endpoint pending_endpoint() const
    {
        return {std::string(model_scheme), std::string(held_address)};
    }

    plexus::io::endpoint unserved_endpoint() const
    {
        return {"unserved", "nowhere"};
    }

    plexus::io::endpoint malformed_endpoint() const
    {
        return {std::string(model_scheme), ""};
    }

private:
    model_bus m_bus;
    model_executor m_ex;
    transport_type m_dialer;
    transport_type m_listener;
};

static_assert(plexus::testing::conformance_adapter<model_adapter<model_flaw::none>>);

}

#endif
