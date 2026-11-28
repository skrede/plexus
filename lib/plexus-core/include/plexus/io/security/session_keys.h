#ifndef HPP_GUARD_PLEXUS_IO_SECURITY_SESSION_KEYS_H
#define HPP_GUARD_PLEXUS_IO_SECURITY_SESSION_KEYS_H

#include <array>
#include <cstddef>
#include <cstdint>

namespace plexus::io::security {

// One end's view of a session's AEAD keys: send seals what this end sends, recv opens what it receives.
struct session_keys
{
    std::uint8_t cipher{0}; // a wire::cipher_offer_bits value
    std::array<std::byte, 32> send{};
    std::array<std::byte, 32> recv{};
};

}

#endif
