#include "floored_tcp.h"
#include "stream_channel_common.h"
#include "test_stream_channel_asio_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace stream_channel_asio_fixture;
using namespace stream_channel_checks;

namespace {

void run_congestion_edge(pio::congestion mode)
{
    floored_tcp::stalled_pair h; // peer adopts but NEVER reads

    constexpr std::size_t cap = 4096;
    // Adopt the connected client end into an accept-mode channel with the small cap.
    pasio::asio_channel ch{h.io, std::move(h.client), stream::stream_inbound_options{}, mode, pio::egress_capacity::of_bytes(cap)};

    std::optional<pio::io_error> err;
    ch.on_error([&](pio::io_error e) { err = e; });

    fill_outbox(h.io, ch, mode, cap, err);
    require_congestion_edge(ch, mode, cap, err);
}

// Each frame's body encodes its index so an out-of-order or corrupted gather is caught, not just a count mismatch.
std::vector<std::byte> indexed_frame(int i)
{
    wire::frame_header hdr{};
    hdr.type               = wire::msg_type::unidirectional;
    const std::string body = "frame-" + std::to_string(i);
    std::vector<std::byte> payload(body.size());
    std::memcpy(payload.data(), body.data(), body.size());
    hdr.payload_len = payload.size();
    std::vector<std::byte> out;
    auto h = wire::encode_header(hdr);
    out.insert(out.end(), h.begin(), h.end());
    out.insert(out.end(), payload.begin(), payload.end());
    return out;
}

// Sends in tight sub-bursts (no pump between) so the send queue backs up and the drive() gather coalesces a
// multi-frame writev; pumps only between sub-bursts.
void send_in_bursts(::asio::io_context &io, pasio::asio_channel &client, int frames)
{
    int sent = 0;
    while(sent < frames)
    {
        for(int b = 0; b < 64 && sent < frames; ++b, ++sent)
            client.send(indexed_frame(sent));
        io.poll();
    }
}

}

TEST_CASE("asio stream channel: the bounded write queue sheds under congestion=drop and stalls "
          "under block",
          "[integration][asio][hardening]")
{
    // The byte-bounded write-queue edge proven over a real (connected) TCP socket whose
    // PEER NEVER READS, so the kernel send buffer fills and async_write stalls — the
    // userspace write queue then accumulates and the byte cap engages deterministically.
    // A small cap (4 KiB) bounds the queue; a stream of 1 KiB frames fills it, after which:
    //   * congestion=drop sheds the overrun at the publisher (dropped_count advances), and
    //   * congestion=block surfaces would_block (the stall edge) and sheds nothing.
    // The queue NEVER grows past the cap (backpressured() stays <= cap).
    //
    // The stall is forced STRUCTURALLY, not by out-pacing the kernel: both endpoints'
    // socket buffers are pinned to the floor (SO_SNDBUF on the channel end, SO_RCVBUF on
    // the never-reading peer) BEFORE adoption, so a few KiB in flight stalls async_write
    // outright. Without this the test depends on writing megabytes faster than the serial
    // drain empties them — a race that asan instrumentation loses (the drain keeps pace,
    // the queue never reaches the cap, and the shed/stall edge never fires).
    run_congestion_edge(pio::congestion::drop_newest);
    run_congestion_edge(pio::congestion::block);
}

// The owner-lifetime proof under a throughput cell. A real loopback pair: the
// client channel sends a sustained burst of distinct frames in tight bursts so the
// serial send queue accumulates a backlog that the gather-write coalesces into ONE
// writev per drain turn. The single completion fires for N frames, so every gathered
// node's owner MUST outlive it — under build-asan a freed owner read by the writev is
// a heap-use-after-free and a leaked node is a leak. The proof is the throughput cell
// running clean AND every distinct frame arriving intact and in order (a coalesced run
// that dropped/aliased an owner would corrupt or lose a frame). Looped for
// reproducibility (a transport claim is never made from one run).
TEST_CASE("asio stream channel: a sustained multi-frame burst gathers into coalesced writes and "
          "delivers every frame intact under asan",
          "[integration][asio][hardening][throughput]")
{
    constexpr int k_iterations = 8;
    constexpr int k_frames     = 2000; // a sustained cell: deep enough to force gathering
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        tcp_loopback h;

        // A generous cap so the burst backlog accumulates (the gather has frames to coalesce)
        // without the cap shedding; congestion=block surfaces nothing while the peer reads.
        constexpr std::size_t cap = 64u * 1024u * 1024u;
        pasio::asio_channel server{h.io, std::move(h.peer), stream::stream_inbound_options{}, pio::congestion::block, pio::egress_capacity::of_bytes(cap)};
        pasio::asio_channel client{h.io, std::move(h.client), stream::stream_inbound_options{}, pio::congestion::block, pio::egress_capacity::of_bytes(cap)};

        std::vector<std::vector<std::byte>> received;
        server.on_data([&](std::span<const std::byte> d) { received.emplace_back(d.begin(), d.end()); });

        send_in_bursts(h.io, client, k_frames);

        auto bound = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while(static_cast<int>(received.size()) < k_frames && std::chrono::steady_clock::now() < bound)
            h.io.poll();

        REQUIRE(static_cast<int>(received.size()) == k_frames); // every frame delivered, none lost to a freed owner
        for(int i = 0; i < k_frames; ++i)
        {
            const std::string body = data_body(received[i]);
            REQUIRE(body == "frame-" + std::to_string(i)); // intact and in FIFO order
        }

        client.close();
        server.close();
        h.io.poll();
    }
}
