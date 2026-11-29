#ifndef HPP_GUARD_PLEXUS_CRYPTO_SEALING_TRANSPORT_H
#define HPP_GUARD_PLEXUS_CRYPTO_SEALING_TRANSPORT_H

#include "plexus/crypto/sealing_channel.h"

#include "plexus/crypto/detail/sealable_schemes.h"

#include "plexus/io/decorating_transport.h"

namespace plexus::crypto {

// A transport serving a scheme engage would refuse does not compose, so a sealing node over a datagram, shared-memory
// or serial leg fails to build instead of refusing every attach. engage's scheme refusal backs this up for a
// composition that hides mux_schemes.
template<typename InnerTransport>
inline constexpr bool sealable_inner_transport = detail::serves_composable_schemes<InnerTransport>();

template<typename Inner>
using sealing_policy = io::decorating_policy<Inner, sealing_channel>;

template<typename InnerTransport, typename Inner>
    requires sealable_inner_transport<InnerTransport>
using sealing_transport = io::decorating_transport<InnerTransport, Inner, sealing_channel>;

}

#endif
