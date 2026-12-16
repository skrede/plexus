// The randomized per-session initial sequence number (RFC 6528 lineage): the udpr
// reliable-data path no longer starts both ends at a predictable 0. The dialer picks a
// random per-session ISN, advertises it in the UDP handshake inner frame, the acceptor
// echoes it (symmetric, exactly like the channel-mode echo), and both ends feed the
// resolved ISN into the reorder-buffer / ARQ ctor seam. An off-path attacker can then no
// longer inject an accepted [kind=reliable-data][seq=0..] segment on the PLAINTEXT udpr
// path (under AEAD the forged segment also dies at the tag check, so this is the
// plaintext-path defense).
#ifndef HPP_GUARD_TESTS_ASIO_TEST_UDP_ISN_COMMON_H
#define HPP_GUARD_TESTS_ASIO_TEST_UDP_ISN_COMMON_H

#include "udp_loopback.h"

#include "plexus/asio/udp_server.h"
#include "plexus/asio/udp_channel.h"
#include "plexus/asio/udp_transport.h"

#include "plexus/wire/udp_envelope.h"

#include "plexus/datagram/detail/udp_handshake_frame.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/buffer.hpp>
#include <asio/io_context.hpp>

#include <asio/ip/udp.hpp>

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <algorithm>

namespace udp_isn_fixture {

namespace pasio = plexus::asio;
namespace wire  = plexus::wire;
namespace pio   = plexus::io;

using ms = std::chrono::milliseconds;

constexpr pasio::udp_transport::arq_type::schedule fast_hs{ms{20}, ms{40}, ms{80}};

inline plexus::datagram::detail::udp_arq_options fast_arq()
{
    return plexus::datagram::detail::udp_arq_options{.window = 64, .initial_rto = ms{20}, .min_rto = ms{10}, .max_rto = ms{80}, .max_retransmit = 12};
}

inline std::vector<std::byte> bytes_of(const std::string &s)
{
    std::vector<std::byte> out(s.size());
    for(std::size_t i = 0; i < s.size(); ++i)
        out[i] = static_cast<std::byte>(s[i]);
    return out;
}

inline std::string str_of(std::span<const std::byte> b)
{
    std::string s(b.size(), '\0');
    for(std::size_t i = 0; i < b.size(); ++i)
        s[i] = static_cast<char>(std::to_integer<unsigned char>(b[i]));
    return s;
}

// A plaintext udpr session over loopback whose accepted end records every delivery.
struct udpr_session
{
    ::asio::io_context io;
    pasio::udp_transport server;
    pasio::udp_transport client;
    std::unique_ptr<pasio::udp_channel> accepted;
    std::unique_ptr<pasio::udp_channel> dialed;
    std::vector<std::string> delivered;

    udpr_session()
            : server{io, pasio::udp_channel::default_max_payload, pasio::udp_transport::arq_type::default_ladder, fast_arq()}
            , client{io, pasio::udp_channel::default_max_payload, fast_hs, fast_arq()}
    {
        plexus::testing::accept_on_loopback(io, server, accepted, [this](std::span<const std::byte> b) { delivered.push_back(str_of(b)); });
        plexus::testing::dial_loopback(io, client, "udpr", server.port(), dialed, accepted);
    }

    udpr_session(const udpr_session &)            = delete;
    udpr_session &operator=(const udpr_session &) = delete;

    void poll_times(std::int32_t polls)
    {
        for(std::int32_t i = 0; i < polls; ++i)
        {
            io.poll();
            if(io.stopped())
                io.restart();
        }
    }
};

}

#endif
