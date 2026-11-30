#ifndef HPP_GUARD_PLEXUS_CRYPTO_SEALING_TRANSPORT_H
#define HPP_GUARD_PLEXUS_CRYPTO_SEALING_TRANSPORT_H

#include "plexus/crypto/sealing_channel.h"

#include "plexus/io/sealable_channel.h"
#include "plexus/io/decorating_transport.h"

namespace plexus::crypto {

template<typename Inner>
using sealing_policy = io::decorating_policy<Inner, sealing_channel>;

// The inner transport must declare its schemes, and each must be one engage seals or one that secures itself (TLS,
// DTLS), so a sealing node over a datagram, shared-memory or serial leg fails to build instead of refusing every
// attach. engage's scheme refusal backs this up for the scheme a channel reports at runtime.
template<typename InnerTransport, typename Inner>
    requires io::sealable_transport<InnerTransport>
using sealing_transport = io::decorating_transport<InnerTransport, Inner, sealing_channel>;

}

#endif
