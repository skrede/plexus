#ifndef HPP_GUARD_PLEXUS_IO_SEALABLE_CHANNEL_H
#define HPP_GUARD_PLEXUS_IO_SEALABLE_CHANNEL_H

#include "plexus/io/security/session_keys.h"

#include <ranges>
#include <concepts>
#include <algorithm>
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

// Stream and whole-message schemes only: datagram legs need a record layer below the envelope, and TLS and DTLS
// secure themselves.
constexpr bool sealable_scheme(std::string_view scheme) noexcept
{
    return scheme == "tcp" || scheme == "unix" || scheme == "inproc";
}

namespace detail {

// A self-securing scheme composes too: engage refuses it, so the seal stays out of the way of the transport's own.
template<typename Transport>
constexpr bool serves_sealable_schemes()
{
    const auto composes = [](std::string_view scheme) { return sealable_scheme(scheme) || self_securing_scheme(scheme); };
    return !std::ranges::empty(Transport::mux_schemes) && std::ranges::all_of(Transport::mux_schemes, composes);
}

}

// An undeclared or empty scheme list would pass vacuously, so a transport composes under a seal only when it declares
// at least one scheme and every one of them seals or secures itself.
template<typename Transport>
concept sealable_transport = requires { Transport::mux_schemes; } && detail::serves_sealable_schemes<Transport>();

}

#endif
