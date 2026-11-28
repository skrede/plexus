#ifndef HPP_GUARD_PLEXUS_CRYPTO_SEALING_TRANSPORT_H
#define HPP_GUARD_PLEXUS_CRYPTO_SEALING_TRANSPORT_H

#include "plexus/crypto/sealing_channel.h"

#include "plexus/io/decorating_transport.h"

#include <string_view>

namespace plexus::crypto {

namespace detail {

template<typename InnerTransport>
constexpr bool carries_no_unsealable_scheme()
{
    if constexpr(requires { InnerTransport::mux_schemes; })
    {
        for(std::string_view scheme : InnerTransport::mux_schemes)
            if(scheme == "udp" || scheme == "udpr" || scheme == "shm")
                return false;
    }
    return true;
}

}

// A datagram or shared-memory leg would need its seal below the envelope or the ring, where a sealing channel cannot
// reach, so a transport serving one of those schemes does not compose. engage's scheme refusal backs this up for a
// composition that hides mux_schemes.
template<typename InnerTransport>
inline constexpr bool sealable_inner_transport = detail::carries_no_unsealable_scheme<InnerTransport>();

template<typename Inner>
using sealing_policy = io::decorating_policy<Inner, sealing_channel>;

template<typename InnerTransport, typename Inner>
    requires sealable_inner_transport<InnerTransport>
using sealing_transport = io::decorating_transport<InnerTransport, Inner, sealing_channel>;

}

#endif
