#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_MUX_DISPATCH_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_MUX_DISPATCH_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/mux_selection.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include <array>
#include <tuple>
#include <memory>
#include <cstddef>
#include <utility>
#include <string_view>
#include <type_traits>

namespace plexus::io::detail {

template<typename C>
std::unique_ptr<polymorphic_byte_channel> mux_wrap(std::unique_ptr<C> ch)
{
    return std::make_unique<polymorphic_byte_channel>(std::make_unique<channel_adapter<C>>(std::move(ch)));
}

template<typename Mux, typename M>
void wire_member(Mux &mux, M &m)
{
    using C = typename M::channel_type;
    m.on_accepted([&mux](std::unique_ptr<C> ch) { mux.m_retiring.deliver_or_retire(mux.m_on_accepted_cb, mux_wrap(std::move(ch))); });
    m.on_dialed([&mux](std::unique_ptr<C> ch, const endpoint &ep) { mux.m_retiring.deliver_or_retire(mux.m_on_dialed_cb, mux_wrap(std::move(ch)), ep); });
    m.on_dial_failed(
            [&mux](const endpoint &ep, io_error e)
            {
                if(mux.m_on_dial_failed_cb)
                    mux.m_on_dial_failed_cb(ep, e);
            });
    m.on_error(
            [&mux](io_error e)
            {
                if(mux.m_on_error_cb)
                    mux.m_on_error_cb(e);
            });
}

template<typename M>
void unwire_member(M &m)
{
    m.on_accepted(nullptr);
    m.on_dialed(nullptr);
    m.on_dial_failed(nullptr);
    m.on_error(nullptr);
}

template<typename Mux, std::size_t I, typename Candidates>
void mux_consider(const Mux &, const endpoint &ep, transport_kind tier, Candidates &out, std::size_t &count)
{
    using M = typename Mux::template member_type<I>;
    if(M::mux_tier != tier)
        return;
    for(std::string_view scheme : M::mux_schemes)
        if(scheme == ep.scheme)
        {
            out[count++] = mux_candidate{I, Mux::template member_prefers_local_fast_v<M>};
            return;
        }
}

template<typename Members, typename F, std::size_t... I>
void mux_dispatch_at(Members &members, std::size_t index, F &&fn, std::index_sequence<I...>)
{
    ((index == I ? (void)fn(std::get<I>(members)) : (void)0), ...);
}

template<typename Mux, typename Candidates, std::size_t... I>
void mux_collect_candidates(const Mux &mux, const endpoint &ep, transport_kind tier, Candidates &out, std::size_t &count, std::index_sequence<I...>)
{
    (mux_consider<Mux, I>(mux, ep, tier, out, count), ...);
}

}

#endif
