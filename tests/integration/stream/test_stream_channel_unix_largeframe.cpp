#include "stream_channel_common.h"
#include "test_stream_channel_unix_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace stream_channel_unix_fixture;
using namespace stream_channel_checks;

// The lifted message-size envelope on the AF_UNIX stream path: one 16 MiB frame over a
// real connected local-socket pair, reassembled byte-equal. The receive channel raises
// its reassembler ceiling + buffer cap above the payload; the send channel's write-queue
// byte cap holds the whole framed message under congestion=block. Looped in-body and
// re-run across process runs (a transport claim is never made from one run); a position
// ramp in the body catches a reorder/corruption, not just a size mismatch.
TEST_CASE("unix stream channel: a 16 MB single frame round-trips byte-identically over a real "
          "local-socket pair, looped",
          "[integration][unix][envelope16]")
{
    namespace pio                            = plexus::io;
    constexpr std::size_t k_payload          = 16u * 1024u * 1024u;
    constexpr std::size_t k_ceiling          = 20u * 1024u * 1024u;
    const stream::stream_inbound_options cfg = large_frame_cfg(k_ceiling);
    constexpr std::size_t k_queue            = k_ceiling + 4u * 1024u * 1024u;

    constexpr int k_iterations = 3;
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        local_pair h;
        pasio::unix_channel server{h.io, std::move(h.peer), cfg, pio::congestion::block, pio::egress_capacity::of_bytes(k_queue)};
        pasio::unix_channel client{h.io, std::move(h.client), cfg, pio::congestion::block, pio::egress_capacity::of_bytes(k_queue)};
        require_frame_round_trip(h.io, server, client, ramp_payload(k_payload));
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
