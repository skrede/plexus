#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_NULL_RELAY_ROLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_NULL_RELAY_ROLE_H

#include "plexus/node_id.h"

#include <cstddef>
#include <type_traits>

namespace plexus::io::detail {

// The leaf twin of relay_role, chosen when the engine has neither a report emitter nor a splice. A
// relay_role over the two null twins would still hold its borrowed references and scan sessions on
// every topic edge, so a leaf holds this empty struct instead and carries no relay code at all.
struct null_relay_role
{
    template<typename... Parts>
    explicit null_relay_role(const Parts &...) noexcept
    {
    }

    template<typename Coordinator>
    void install(Coordinator &) noexcept
    {
    }

    void withdraw(const node_id &) noexcept
    {
    }

    void reassert() noexcept
    {
    }

    template<typename Engine>
    void on_ready(Engine &, const node_id &) noexcept
    {
    }

    template<typename Engine>
    void maybe_refresh(Engine &, const node_id &) noexcept
    {
    }

    template<typename Engine>
    void note_decline(Engine &, const node_id &, bool) noexcept
    {
    }

    void clear_decline(const node_id &) noexcept
    {
    }

    std::size_t reported_count() const noexcept
    {
        return 0;
    }

    bool reports(const node_id &) const noexcept
    {
        return false;
    }

    bool declines(const node_id &) const noexcept
    {
        return false;
    }
};

static_assert(std::is_empty_v<null_relay_role>);

}

#endif
