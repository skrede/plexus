#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_INTERNAL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_INTERNAL_H

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class slot_identity;

// Only the classes granted here can mint a tag, so a member that takes one is reachable from those classes alone.
class engine_internal_t
{
    engine_internal_t() = default;

    template<typename Policy, typename Transport, typename Clock>
    friend class slot_identity;
};

}

#endif
