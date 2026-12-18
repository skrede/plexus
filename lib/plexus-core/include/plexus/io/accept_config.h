#ifndef HPP_GUARD_PLEXUS_IO_ACCEPT_CONFIG_H
#define HPP_GUARD_PLEXUS_IO_ACCEPT_CONFIG_H

#include <chrono>
#include <cstdint>

namespace plexus::io {

// A zero handshake_timeout or a zero pending_cap leaves that bound off; a transport with no such bound ignores it.
struct accept_config
{
    std::chrono::nanoseconds handshake_timeout{std::chrono::seconds(5)};
    std::uint32_t pending_cap{100};
};

}

#endif
