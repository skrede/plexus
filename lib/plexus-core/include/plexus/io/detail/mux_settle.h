#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_MUX_SETTLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_MUX_SETTLE_H

#include "plexus/io/detail/pending_ops.h"

#include "plexus/detail/compat.h"

#include <array>
#include <cstddef>
#include <utility>

namespace plexus::io::detail {

// The closed notices a multiplexer's members owe it. Each counts as one operation from the start, so a member that
// closed before the multiplexer did is already accounted for when the multiplexer closes.
template<std::size_t Members>
class mux_settle
{
public:
    explicit mux_settle(plexus::detail::move_only_function<void()> settled)
            : m_ops()
            , m_reported{}
    {
        for(std::size_t member = 0; member < Members; ++member)
            m_ops.begin();
        m_ops.on_settled(std::move(settled));
    }

    mux_settle(const mux_settle &)            = delete;
    mux_settle &operator=(const mux_settle &) = delete;

    pending_ops &pending() noexcept
    {
        return m_ops;
    }

    bool reported(std::size_t member) const noexcept
    {
        return m_reported[member];
    }

    void report(std::size_t member)
    {
        if(!std::exchange(m_reported[member], true))
            m_ops.end();
    }

private:
    pending_ops m_ops;
    std::array<bool, Members> m_reported;
};

}

#endif
