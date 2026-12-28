#ifndef HPP_GUARD_PLEXUS_IO_SESSION_STATE_H
#define HPP_GUARD_PLEXUS_IO_SESSION_STATE_H

#include <cstdint>

namespace plexus::io {

enum class session_state : std::uint8_t
{
    handshaking,
    // The keys are installed, but the dialer has not yet proven that it holds them.
    awaiting_confirm,
    established,
    // Every subscribe replayed at establishment has been answered.
    ready,
    // Lost the duplicate comparison: detached, and closed quietly after one handshake window.
    demoted,
    closed
};

// Neither switch has a default arm, so a new state fails the build under -Wswitch until each gives it a verdict.
constexpr bool is_established(session_state state) noexcept
{
    switch(state)
    {
        case session_state::established:
        case session_state::ready:
            return true;
        case session_state::handshaking:
        case session_state::awaiting_confirm:
        case session_state::demoted:
        case session_state::closed:
            return false;
    }
    return false;
}

constexpr bool has_ended(session_state state) noexcept
{
    switch(state)
    {
        case session_state::closed:
            return true;
        case session_state::handshaking:
        case session_state::awaiting_confirm:
        case session_state::established:
        case session_state::ready:
        case session_state::demoted:
            return false;
    }
    return false;
}

}

#endif
