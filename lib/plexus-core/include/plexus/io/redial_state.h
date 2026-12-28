#ifndef HPP_GUARD_PLEXUS_IO_REDIAL_STATE_H
#define HPP_GUARD_PLEXUS_IO_REDIAL_STATE_H

#include <cstdint>

namespace plexus::io {

enum class redial_state : std::uint8_t
{
    idle,
    dialing,
    // The dial was answered; its channel waits for the old session to drain.
    installing,
    // The channel is installed; its session still owes the driver a result.
    handed_over,
    connected,
    backing_off,
    surrendered,
    refused,
    // Only a fresh start re-authorizes a dial.
    denied,
    closed
};

}

#endif
