#ifndef HPP_GUARD_PLEXUS_IO_MULTIPLEXING_TRANSPORT_H
#define HPP_GUARD_PLEXUS_IO_MULTIPLEXING_TRANSPORT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/mux_selection.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include "plexus/io/detail/mux_settle.h"
#include "plexus/io/detail/mux_dispatch.h"
#include "plexus/io/detail/retiring_table.h"
#include "plexus/io/detail/transport_sinks.h"

#include "plexus/detail/expected.h"

#include <span>
#include <array>
#include <tuple>
#include <cstddef>
#include <utility>
#include <string_view>
#include <type_traits>

namespace plexus::io {

// A member transport composed into a multiplexer: it presents the typed completion setters against
// its OWN concrete channel (M::channel_type — NOT the erased polymorphic_byte_channel, so it does
// NOT satisfy transport_backend against the multiplexer's policy) plus listen/dial/close, and
// advertises the schemes it serves and its locality tier so the multiplexer routes over the pack.
// A member that declares `static constexpr bool mux_dialable = false` is kept out of dial, listen and cancel routing.
template<typename M>
concept mux_member = transport_verbs<M, typename M::channel_type> && requires {
    { M::mux_schemes } -> std::convertible_to<std::span<const std::string_view>>;
    { M::mux_tier } -> std::convertible_to<transport_kind>;
};

// The variadic multiplexing transport_backend: it BORROWS a pack of member transports + a
// transport_selector + a selection hook, and presents the single erased transport_backend surface
// the engine drives unchanged. On dial/listen it resolves ONE member by scheme over the pack
// (locality wins first). The borrowed members MUST outlive this object; the owner sequences teardown.
template<mux_member... Members>
class multiplexing_transport : protected detail::transport_sinks<polymorphic_byte_channel>
{
    using sinks_type = detail::transport_sinks<polymorphic_byte_channel>;

public:
    template<std::size_t I>
    using member_type = std::remove_reference_t<std::tuple_element_t<I, std::tuple<Members...>>>;
    template<typename M>
    static constexpr bool member_prefers_local_fast_v = member_prefers_local_fast<M>::value;

    explicit multiplexing_transport(io::post_fn post, Members &...members, transport_selector selector = {}, selection_hook hook = first_candidate{})
            : sinks_type(std::move(post))
            , m_selector(selector)
            , m_members(members...)
            , m_hook(std::move(hook))
            , m_settle([this] { this->notify_closed(); })
            , m_retiring()
    {
        std::apply([this](auto &...m) { (detail::wire_member(*this, m), ...); }, m_members);
        detail::mux_watch_closed(m_settle, m_members, std::index_sequence_for<Members...>{});
    }

    multiplexing_transport(const multiplexing_transport &)            = delete;
    multiplexing_transport &operator=(const multiplexing_transport &) = delete;

    // After close() a member that reported its own close carries none of these sinks, and may carry another owner's.
    ~multiplexing_transport()
    {
        if(!m_settle.pending().closing())
            std::apply([](auto &...m) { (detail::unwire_member(m), ...); }, m_members);
        detail::mux_withdraw_closed(m_settle, m_members, std::index_sequence_for<Members...>{});
    }

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    listen_result listen(const endpoint &ep)
    {
        listen_result bound = plexus::detail::unexpected(io_error::unsupported);
        dispatch(route_of(ep), [&](auto &m) { bound = m.listen(ep); });
        return bound;
    }

    void dial(const endpoint &ep, dial_token token = {})
    {
        const std::size_t route = route_of(ep);
        if(route >= sizeof...(Members))
            return refuse_dial(ep, token);
        dispatch(route, [&](auto &m) { detail::mux_dial(m, ep, token); });
    }

    // Never routed: the selection hook may acquire a medium, or pick another member than the one that dialed.
    void cancel_dial(const endpoint &ep, dial_token token = {})
    {
        std::apply([&](auto &...m) { (detail::mux_cancel_dial(m, ep, token), ...); }, m_members);
    }

    void set_accept_config(const accept_config &cfg)
    {
        for_each_member([&cfg](auto &m) { m.set_accept_config(cfg); });
    }

    // A member detached first retires whatever it still completes into its own table. The close is itself one
    // operation, so a member that reports from inside its own close() settles nothing before the last one is closed.
    void close()
    {
        if(m_settle.pending().closing())
            return;
        m_settle.pending().begin();
        m_settle.pending().close();
        detail::mux_close_members(m_settle, m_members, std::index_sequence_for<Members...>{});
        m_settle.pending().end();
    }

    // Apply fn to each borrowed member by reference (cold-path): the caller selects the member it
    // cares about with an if-constexpr capability check, so a member lacking the verb is a no-op.
    template<typename F>
    void for_each_member(F &&fn)
    {
        std::apply([&](auto &...m) { (fn(m), ...); }, m_members);
    }

private:
    transport_selector m_selector;
    std::tuple<Members &...> m_members;
    selection_hook m_hook;
    detail::mux_settle<sizeof...(Members)> m_settle;
    detail::retiring_table<polymorphic_byte_channel> m_retiring;

    template<typename Mux, typename M>
    friend void detail::wire_member(Mux &, M &);
    template<typename Mux, std::size_t I, typename Candidates>
    friend void detail::mux_consider(const Mux &, const endpoint &, transport_kind, Candidates &, std::size_t &);

    // The resolved member tier for an endpoint: locality wins first, so a remote member never
    // serves a same-host-confined peer even though it rides the remote tier.
    transport_kind tier_of(const endpoint &ep) const noexcept
    {
        return m_selector.select(ep, m_selector.reliability_of_scheme(ep.scheme));
    }

    // Search the pack for the members serving ep.scheme within its tier, then let the selection hook
    // pick one. A scheme no dialable member advertises in its tier resolves to no index of the pack.
    std::size_t route_of(const endpoint &ep) noexcept
    {
        const transport_kind tier = tier_of(ep);
        std::array<mux_candidate, sizeof...(Members)> candidates{};
        std::size_t count = 0;
        detail::mux_collect_candidates(*this, ep, tier, candidates, count, std::index_sequence_for<Members...>{});
        if(count == 0)
            return sizeof...(Members);
        return m_hook(ep, {candidates.data(), count});
    }

    // The count ends before the report runs, because the sink it reaches may destroy the multiplexer.
    void refuse_dial(const endpoint &ep, dial_token token = {})
    {
        m_settle.pending().begin();
        this->post(
                [this, ep, token]
                {
                    m_settle.pending().end();
                    this->report_dial_failed(ep, io_error::unsupported, token);
                });
    }

    template<typename F>
    void dispatch(std::size_t index, F &&fn)
    {
        detail::mux_dispatch_at(m_members, index, std::forward<F>(fn), std::index_sequence_for<Members...>{});
    }
};

}

#endif
