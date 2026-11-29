#ifndef HPP_GUARD_PLEXUS_CRYPTO_DETAIL_SEALABLE_SCHEMES_H
#define HPP_GUARD_PLEXUS_CRYPTO_DETAIL_SEALABLE_SCHEMES_H

#include "plexus/io/sealable_channel.h"

#include <string_view>

namespace plexus::crypto::detail {

// Stream and whole-message schemes only: datagram legs need a record layer below the envelope, and TLS and DTLS
// secure themselves.
constexpr bool sealable_scheme(std::string_view scheme) noexcept
{
    return scheme == "tcp" || scheme == "unix" || scheme == "inproc";
}

// A self-securing scheme composes too: engage refuses it, so the seal stays out of the way of the transport's own.
template<typename InnerTransport>
constexpr bool serves_composable_schemes()
{
    if constexpr(requires { InnerTransport::mux_schemes; })
    {
        for(std::string_view scheme : InnerTransport::mux_schemes)
            if(!sealable_scheme(scheme) && !io::self_securing_scheme(scheme))
                return false;
    }
    return true;
}

}

#endif
