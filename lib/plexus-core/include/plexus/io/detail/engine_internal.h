#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_INTERNAL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_INTERNAL_H

#include "plexus/io/transport_backend.h"

#include "plexus/policy.h"

namespace plexus::io {

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
class routing_engine;

}

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class slot_wiring;

template<typename Policy, typename Transport, typename Clock>
class slot_identity;

template<typename Policy>
class handshake_admission;

template<typename Policy>
class session_events;

template<typename Policy>
class subscribe_retry;

// Only the classes granted here can mint a tag, so a member that takes one is reachable from those classes alone.
class engine_internal_t
{
    engine_internal_t() = default;

    template<typename Policy, typename Transport, typename Clock>
    friend class slot_wiring;

    template<typename Policy, typename Transport, typename Clock>
    friend class slot_identity;

    template<typename Policy>
    friend class handshake_admission;

    template<typename Policy>
    friend class session_events;

    template<typename Policy>
    friend class subscribe_retry;

    template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
             typename PeerReportEmitter, typename ForwardSplice>
        requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
    friend class io::routing_engine;
};

}

#endif
