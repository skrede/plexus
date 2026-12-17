#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_INTERNAL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_INTERNAL_H

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class slot_wiring;

template<typename Policy, typename Transport, typename Clock>
class slot_identity;

template<typename Policy>
class handshake_admission;

template<typename Policy>
class handshake_driver;

template<typename Policy>
class handshake_replies;

template<typename Policy>
class inbound_delivery;

template<typename Policy>
class session_events;

template<typename Policy>
class session_intake;

template<typename Policy>
class subscribe_retry;

template<typename Policy, typename Clock, typename LivelinessStorage, typename Registry, typename Routes, typename GraphHub, typename Relay>
class awareness_sweep;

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
    friend class handshake_driver;

    template<typename Policy>
    friend class handshake_replies;

    template<typename Policy>
    friend class inbound_delivery;

    template<typename Policy>
    friend class session_events;

    template<typename Policy>
    friend class session_intake;

    template<typename Policy>
    friend class subscribe_retry;

    template<typename Policy, typename Clock, typename LivelinessStorage, typename Registry, typename Routes, typename GraphHub, typename Relay>
    friend class awareness_sweep;
};

}

#endif
