#ifndef HPP_GUARD_PLEXUS_IO_SEALABLE_CHANNEL_H
#define HPP_GUARD_PLEXUS_IO_SEALABLE_CHANNEL_H

#include "plexus/io/security/session_keys.h"

#include <concepts>
#include <string_view>

namespace plexus::io {

// engage installs a session's keys and returns false when the channel cannot seal under them.
template<typename C>
concept sealable_channel = requires(C &c, const security::session_keys &keys) {
    { c.engage(keys) } -> std::same_as<bool>;
};

// The transport below authenticates and encrypts every frame itself, as TLS and DTLS do, so a seal above it would
// only double-wrap.
template<typename C>
concept self_securing_channel = requires { requires C::self_securing; };

// The schemes of the self-securing transports, for a check that sees only a channel's endpoint.
constexpr bool self_securing_scheme(std::string_view scheme) noexcept
{
    return scheme == "tls" || scheme == "dtls";
}

}

#endif
