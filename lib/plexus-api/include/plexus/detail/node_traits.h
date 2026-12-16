#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_TRAITS_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_TRAITS_H

#include "plexus/detail/node_security.h"

#include "plexus/muxify.h"
#include "plexus/target_profile.h"

#include "plexus/io/transport_backend.h"
#include "plexus/io/intra_node_transport.h"
#include "plexus/io/multiplexing_transport.h"

#include <tuple>
#include <type_traits>

namespace plexus::detail {

template<typename Policy, typename... Transports>
using node_engine_policy = std::conditional_t<sizeof...(Transports) == 1, Policy, muxify<Policy>>;

template<typename Policy, typename... Transports>
constexpr bool pack_has_intra_node = (std::is_same_v<Transports, io::intra_node_transport<Policy>> || ...);

// The variadic constructor lets the node construct either glue kind from the same arguments; this one ignores them.
struct no_mux_glue
{
    no_mux_glue() = default;

    template<typename... Ignored>
    explicit no_mux_glue(Ignored &&...) noexcept
    {
    }
};

// A `::type` indirection rather than std::conditional_t, so the multiplexing_transport branch is
// never instantiated for a single transport (eager instantiation would fail mux_member for it).
template<bool Single, typename... Transports>
struct mux_selection
{
    using transport = io::multiplexing_transport<Transports...>;
    using glue      = io::multiplexing_transport<Transports...>;
};

template<typename... Transports>
struct mux_selection<true, Transports...>
{
    using transport = std::tuple_element_t<0, std::tuple<Transports...>>;
    using glue      = no_mux_glue;
};

template<typename... Transports>
using node_engine_transport = typename mux_selection<sizeof...(Transports) == 1, Transports...>::transport;

template<typename... Transports>
using node_mux_glue = typename mux_selection<sizeof...(Transports) == 1, Transports...>::glue;

template<typename Profile, typename... Transports>
concept node_composition = target_profile<Profile> && (sizeof...(Transports) >= 1) &&
        (sizeof...(Transports) == 1 ? io::transport_backend<std::tuple_element_t<0, std::tuple<Transports..., void>>, typename profile_traits<Profile>::policy>
                                    : (io::mux_member<Transports> && ...)) &&
        seals_declared_schemes<typename profile_traits<Profile>::policy::byte_channel_type, Transports...>;

template<typename... Transports>
node_engine_transport<Transports...> &engine_leaf([[maybe_unused]] node_mux_glue<Transports...> &glue, [[maybe_unused]] Transports &...transports) noexcept
{
    if constexpr(sizeof...(Transports) == 1)
        return std::get<0>(std::tie(transports...));
    else
        return glue;
}

}

#endif
