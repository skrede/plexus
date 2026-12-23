#ifndef HPP_GUARD_TESTS_CONFORMANCE_DECORATOR_ADAPTER_H
#define HPP_GUARD_TESTS_CONFORMANCE_DECORATOR_ADAPTER_H

#include "inproc_adapter.h"
#include "prepared_transport.h"

#include "plexus/io/wire_capturing_transport.h"

#include "plexus/io/recording/wire_record.h"

#include "plexus/testing/conformance_adapter.h"

#include <span>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace conformance_decorator {

// Both ends are wrapped, and every delivered channel records its frames, so the kit reaches the in-process transport
// only through the decorator and its live tap.
class decorator_adapter : private conformance_inproc::inproc_adapter
{
    using inner_adapter = conformance_inproc::inproc_adapter;
    using capture_type  = plexus::io::wire_capturing_transport<inner_adapter::transport_type, conformance_inproc::channel_policy>;

public:
    using transport_type = conformance_inproc::prepared_transport<capture_type>;
    using channel_type   = transport_type::channel_type;

    static constexpr std::string_view name = "wire capture";

    using inner_adapter::config;
    using inner_adapter::malformed_endpoint;
    using inner_adapter::pending_endpoint;
    using inner_adapter::pump;
    using inner_adapter::pump_budget;
    using inner_adapter::refused_endpoint;
    using inner_adapter::served_endpoint;
    using inner_adapter::unserved_endpoint;

    decorator_adapter()
            : m_frames()
            , m_dialer(inner_adapter::dialer(), [this](channel_type &channel) { capture(channel); })
            , m_listener(inner_adapter::listener(), [this](channel_type &channel) { capture(channel); })
    {
    }

    decorator_adapter(const decorator_adapter &)            = delete;
    decorator_adapter &operator=(const decorator_adapter &) = delete;

    transport_type &listener() noexcept
    {
        return m_listener;
    }

    transport_type &dialer() noexcept
    {
        return m_dialer;
    }

private:
    std::vector<std::vector<std::byte>> m_frames;
    transport_type m_dialer;
    transport_type m_listener;

    void capture(channel_type &channel)
    {
        channel.on_wire([&frames = m_frames](plexus::io::recording::wire_direction, std::uint64_t, std::span<const std::byte> bytes)
                        { frames.emplace_back(bytes.begin(), bytes.end()); });
    }
};

static_assert(plexus::testing::conformance_adapter<decorator_adapter>);

}

#endif
