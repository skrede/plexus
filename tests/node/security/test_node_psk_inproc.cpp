#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"
#include "in_memory_byte_sink.h"

#include "plexus/node.h"
#include "plexus/node_options.h"
#include "plexus/wire_capture_qos.h"

#include "plexus/crypto/sealing_transport.h"

#include "plexus/io/wire_capturing_transport.h"

#include "plexus/io/recording/record_decode.h"
#include "plexus/io/recording/record_envelope.h"
#include "plexus/io/recording/record_stream_reader.h"

#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_transport.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <vector>
#include <cstddef>
#include <algorithm>

using namespace node_psk_fixture;

namespace {

using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_transport;
using plexus::io::recording::decoded_record;

using capture_policy    = plexus::io::wire_capturing_policy<inproc_policy>;
using capture_transport = plexus::io::wire_capturing_transport<inproc_transport<>, inproc_policy>;

// The recorder's channel sits under the seal, so a ciphertext-position capture records the sealed frames.
struct captured_layer
{
    using transport_type = plexus::crypto::sealing_transport<capture_transport, capture_policy>;
    using node_type      = plexus::node<plexus::crypto::sealing_policy<capture_policy>, transport_type>;

    capture_transport capture;
    transport_type outer;

    explicit captured_layer(inproc_transport<> &inner)
            : capture(inner)
            , outer(capture)
    {
    }
};

template<typename Rig>
bool exchanges_marker(Rig &rig)
{
    return poll_until(rig.ex, [&] { return rig.link.connected(); }) && delivers_marker(rig.link.a, rig.link.b, rig.ex) && echoes_marker(rig.link.a, rig.link.b, rig.ex);
}

std::vector<decoded_record> wire_frames(std::span<const std::byte> stream)
{
    plexus::io::recording::record_stream_reader reader{stream};
    plexus::io::recording::stream_definitions defs;
    REQUIRE(reader.read_definitions(defs));
    std::vector<decoded_record> records;
    REQUIRE(reader.recover(records).header_ok);
    std::erase_if(records, [](const decoded_record &r) { return r.category != plexus::io::recording::record_category::wire_frame; });
    return records;
}

}

TEST_CASE("psk node inproc: two PSK nodes exchange pub/sub and RPC sealed, the marker absent from every tapped send", "[node][security][psk]")
{
    const psk_credentials creds = make_credentials(0x51);
    inproc_rig<sealed_inproc> rig{psk_opts(&creds), psk_opts(&creds)};

    REQUIRE(exchanges_marker(rig));
    REQUIRE(rig.link.quiet());
    REQUIRE_FALSE(tapped().empty());
    REQUIRE_FALSE(tapped_contains(k_marker));
}

TEST_CASE("psk node inproc: the same nodes without credentials send the marker in clear", "[node][security][psk]")
{
    inproc_rig<tapped_inproc> rig{psk_opts(nullptr), psk_opts(nullptr)};

    REQUIRE(exchanges_marker(rig));
    REQUIRE(tapped_contains(k_marker));
}

TEST_CASE("psk node inproc: a ciphertext-position wire capture under the seal records the sealed frames", "[node][security][psk]")
{
    const psk_credentials creds   = make_credentials(0x51);
    plexus::node_options captured = psk_opts(&creds);
    captured.wire                 = plexus::wire_capture_qos{.enabled = true, .position = plexus::wire_crypto_position::ciphertext};
    inproc_rig<captured_layer> rig{captured, psk_opts(&creds)};
    in_memory_byte_sink sink;
    auto recorder = rig.link.a.record(sink);

    REQUIRE(exchanges_marker(rig));
    while(recorder.pump())
        ;
    recorder.flush();

    const std::vector<decoded_record> frames = wire_frames(sink.bytes());
    REQUIRE_FALSE(frames.empty());
    REQUIRE(std::ranges::none_of(frames, [](const decoded_record &f) { return !std::ranges::search(f.payload, k_marker).empty(); }));
}
