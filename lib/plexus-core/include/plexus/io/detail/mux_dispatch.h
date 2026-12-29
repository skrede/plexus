#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_MUX_DISPATCH_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_MUX_DISPATCH_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/mux_selection.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include <array>
#include <tuple>
#include <memory>
#include <cstddef>
#include <utility>
#include <algorithm>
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
    m.on_accepted([&mux](std::unique_ptr<C> ch) { mux.m_retiring.deliver_or_retire(mux.accepted_sink(), mux_wrap(std::move(ch))); });
    m.on_dialed([&mux](std::unique_ptr<C> ch, const endpoint &ep, dial_token token = {}) { mux.m_retiring.deliver_or_retire(mux.dialed_sink(), mux_wrap(std::move(ch)), ep, token); });
    m.on_dial_failed([&mux](const endpoint &ep, io_error e, dial_token token = {}) { mux.report_dial_failed(ep, e, token); });
    m.on_error([&mux](io_error e) { mux.report_error(e); });
}

template<typename M>
void unwire_member(M &m)
{
    m.on_accepted(nullptr);
    m.on_dialed(nullptr);
    m.on_dial_failed(nullptr);
    m.on_error(nullptr);
}

template<typename Settle, typename M>
void mux_watch_member(Settle &settle, M &m, std::size_t index)
{
    m.on_closed(
            [&settle, &m, index]
            {
                if(settle.pending().closing())
                    m.on_dial_failed(nullptr);
                settle.report(index);
            });
}

template<typename Settle, typename Members, std::size_t... I>
void mux_watch_closed(Settle &settle, Members &members, std::index_sequence<I...>)
{
    (mux_watch_member(settle, std::get<I>(members), I), ...);
}

// A closing member still reports the dials its close ends, so it keeps that sink until it reports its own close. One
// that has already reported gives no later notice to withdraw the sink at.
template<typename M>
void mux_close_member(M &m, bool reported)
{
    m.on_accepted(nullptr);
    m.on_dialed(nullptr);
    m.on_error(nullptr);
    if(reported)
        m.on_dial_failed(nullptr);
    m.close();
}

template<typename Settle, typename Members, std::size_t... I>
void mux_close_members(const Settle &settle, Members &members, std::index_sequence<I...>)
{
    (mux_close_member(std::get<I>(members), settle.reported(I)), ...);
}

template<typename M>
void mux_withdraw_member(M &m)
{
    m.on_dial_failed(nullptr);
    m.on_closed(nullptr);
}

// A member that has reported no longer holds the multiplexer's handlers, and may carry a later owner's.
template<typename Settle, typename Members, std::size_t... I>
void mux_withdraw_closed(const Settle &settle, Members &members, std::index_sequence<I...>)
{
    ((settle.reported(I) ? (void)0 : mux_withdraw_member(std::get<I>(members))), ...);
}

template<typename M>
constexpr bool mux_dialable() noexcept
{
    if constexpr(requires { M::mux_dialable; })
        return M::mux_dialable;
    else
        return true;
}

template<typename M>
bool mux_serves(const endpoint &ep)
{
    return mux_dialable<M>() && std::ranges::find(M::mux_schemes, std::string_view(ep.scheme)) != std::ranges::end(M::mux_schemes);
}

template<typename M>
void mux_dial(M &m, const endpoint &ep, dial_token token = {})
{
    if constexpr(requires { m.dial(ep, token); })
        m.dial(ep, token);
    else
        m.dial(ep);
}

template<typename M>
void mux_cancel_dial(M &m, const endpoint &ep, dial_token token = {})
{
    if(!mux_serves<M>(ep))
        return;
    if constexpr(requires { m.cancel_dial(ep, token); })
        m.cancel_dial(ep, token);
    else
        m.cancel_dial(ep);
}

template<typename Mux, std::size_t I, typename Candidates>
void mux_consider(const Mux &, const endpoint &ep, transport_kind tier, Candidates &out, std::size_t &count)
{
    using M = typename Mux::template member_type<I>;
    if(M::mux_tier == tier && mux_serves<M>(ep))
        out[count++] = mux_candidate{I, Mux::template member_prefers_local_fast_v<M>};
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
