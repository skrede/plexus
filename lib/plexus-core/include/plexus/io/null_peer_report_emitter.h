#ifndef HPP_GUARD_PLEXUS_IO_NULL_PEER_REPORT_EMITTER_H
#define HPP_GUARD_PLEXUS_IO_NULL_PEER_REPORT_EMITTER_H

#include "plexus/io/report_options.h"

#include "plexus/node_id.h"

#include <cstddef>
#include <cstdint>

namespace plexus::io {

// The non-relay twin of peer_report_emitter, with the same surface and no state, so a node not
// spelled relay<> instantiates no peer_report send path and one template parameter threads both.
struct null_peer_report_emitter
{
    template<typename Table, typename Sink>
    void note_origin(const report_universe_ctx &, const node_id &, std::uint32_t, const Table &, Sink &&) noexcept
    {
    }

    template<typename Sink>
    void withdraw(const node_id &, Sink &&) noexcept
    {
    }

    template<typename Sink>
    void replay(const node_id &, Sink &&) const noexcept
    {
    }

    template<typename Sink>
    void reassert(Sink &&) noexcept
    {
    }

    bool mark_decline(const node_id &, bool) noexcept
    {
        return false;
    }

    void clear_decline(const node_id &) noexcept
    {
    }

    bool declines(const node_id &) const noexcept
    {
        return false;
    }

    std::size_t reported_count() const noexcept
    {
        return 0;
    }

    bool reports(const node_id &) const noexcept
    {
        return false;
    }
};

}

#endif
