#ifndef HPP_GUARD_TESTS_CONFORMANCE_SEALING_ADAPTER_H
#define HPP_GUARD_TESTS_CONFORMANCE_SEALING_ADAPTER_H

#include "inproc_adapter.h"
#include "prepared_transport.h"

#include "plexus/crypto/sealing_transport.h"

#include "plexus/wire/handshake.h"

#include "plexus/io/security/session_keys.h"

#include "plexus/testing/conformance_adapter.h"

#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <string_view>

namespace conformance_sealing {

// Every delivered channel is engaged before the kit sees it, so each scenario runs sealed. The two ends hold the same
// two keys in opposite roles, as a session's handshake leaves them.
class sealing_adapter : private conformance_inproc::inproc_adapter
{
    using inner_adapter = conformance_inproc::inproc_adapter;
    using sealed_type   = plexus::crypto::sealing_transport<inner_adapter::transport_type, conformance_inproc::channel_policy>;

public:
    using transport_type = conformance_inproc::prepared_transport<sealed_type>;
    using channel_type   = transport_type::channel_type;

    static constexpr std::string_view name = "sealing";

    using inner_adapter::config;
    using inner_adapter::malformed_endpoint;
    using inner_adapter::pending_endpoint;
    using inner_adapter::pump;
    using inner_adapter::pump_budget;
    using inner_adapter::refused_endpoint;
    using inner_adapter::served_endpoint;
    using inner_adapter::unserved_endpoint;

    sealing_adapter()
            : m_dialer(inner_adapter::dialer(), [](channel_type &channel) { engage(channel, dialer_key, listener_key); })
            , m_listener(inner_adapter::listener(), [](channel_type &channel) { engage(channel, listener_key, dialer_key); })
    {
    }

    sealing_adapter(const sealing_adapter &)            = delete;
    sealing_adapter &operator=(const sealing_adapter &) = delete;

    transport_type &listener() noexcept
    {
        return m_listener;
    }

    transport_type &dialer() noexcept
    {
        return m_dialer;
    }

private:
    static constexpr std::byte dialer_key{0x11};
    static constexpr std::byte listener_key{0x22};

    transport_type m_dialer;
    transport_type m_listener;

    static void engage(channel_type &channel, std::byte send, std::byte recv)
    {
        plexus::io::security::session_keys keys{.cipher = plexus::wire::cipher_offer_bits::chacha20_poly1305};
        keys.send.fill(send);
        keys.recv.fill(recv);
        REQUIRE(channel.engage(keys));
    }
};

static_assert(plexus::testing::conformance_adapter<sealing_adapter>);

}

#endif
