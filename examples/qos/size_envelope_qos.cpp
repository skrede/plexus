// The single-message size envelope, end to end. A publisher node and a subscriber
// node share one io_context and one static-discovery table over TCP loopback, so the
// example is self-contained and self-verifying — no second shell, no mDNS.
//
// It documents the operator knobs that govern how large a single message may be:
//
//   1. the node-level default ceiling — the transport ctor's global_default, set here to
//      16 MiB so a 16 MB single message clears the per-MESSAGE receive ceiling on BOTH
//      ends (the shipped default is the smaller global_default_max_message_bytes = 8 MiB,
//      printed for reference);
//   2. the always-on aggregate reassembly-memory budget — the transport ctor's
//      reassembly_memory_budget, raised above the 16 MiB default so the 16 MB message
//      also clears the connection-shared backstop that bounds attacker-controlled
//      reassembly memory (the budget gates admit independently of any single message's
//      declared size, so it is the real bound);
//   3. the per-topic override field — topic_qos.max_message_bytes — and the pure helper
//      io::effective_max(topic, node_default) that resolves a topic's ceiling: its own
//      override when set, else the node default.
//
// A 16 MB message round-trips byte-for-byte on the raised ceiling; a message past the
// ceiling is refused by the receiver's reassembler and never delivered.

#include "patterned_payload.h"

#include "plexus/node.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/node_options.h"

#include "plexus/io/message_info.h"
#include "plexus/io/fragmentation.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/stream/stream_inbound.h"

#include <asio/io_context.hpp>

#include <span>
#include <chrono>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <iostream>

namespace pasio  = plexus::asio;
namespace pio    = plexus::io;
namespace wire   = plexus::wire;
namespace stream = plexus::stream;

namespace {

using node_t = plexus::node<pasio::asio_policy, pasio::asio_transport>;

plexus::node_options node_opts(const char *name, bool eager, std::uint64_t seed)
{
    plexus::node_options opts;
    opts.name         = name;
    opts.dial_eagerly = eager; // one eager dialer converges the loopback link
    opts.redial_seed  = seed;
    return opts;
}

template<typename Pred>
void pump_until(::asio::io_context &io, Pred pred,
                std::chrono::seconds bound = std::chrono::seconds{20})
{
    auto deadline = std::chrono::steady_clock::now() + bound;
    while(!pred() && std::chrono::steady_clock::now() < deadline)
    {
        io.poll();
        if(io.stopped())
            io.restart();
    }
}

// The two operator-facing size knobs, raised for the 16 MB path. global_default is the
// node default per-MESSAGE ceiling stamped onto every minted channel (send + receive);
// reassembly_budget is the aggregate backstop that gates admit independently, so it
// must exceed the 16 MB target for that message to be reassembled. Both ends must
// raise the ceiling — the receive ceiling defends the SUBSCRIBER's own memory.
constexpr std::size_t k_message_16mb = 16u * 1024u * 1024u;
// The node ceiling is the 16 MB message plus a small framing allowance (the pub/sub
// frame carries the topic + a header above the raw payload, so the on-wire payload_len
// is a touch above the message itself).
constexpr std::size_t k_node_ceiling =
    k_message_16mb + 1u * 1024u * 1024u;                         // raised above the 8 MiB default
constexpr std::size_t k_reassembly_budget = 48u * 1024u * 1024u; // room for the 16 MB message

// Only TWO knobs govern the large-message path: the per-MESSAGE ceiling (the sole size
// authority) and the aggregate reassembly budget (the receive-side memory backstop). The
// send-side write-queue cap is a back-pressure backlog knob, NOT a message-size bound, so
// it stays at its default — a within-ceiling message always sends regardless of the cap.
pasio::asio_transport make_transport(::asio::io_context &io)
{
    return pasio::asio_transport{io,
                                 stream::stream_inbound_options{},
                                 /*no_delay=*/true,
                                 pio::congestion::block,
                                 pio::egress_capacity::bounded_default(),
                                 /*socket_options=*/{},
                                 k_node_ceiling,
                                 k_reassembly_budget};
}

// The per-topic override field + the pure resolver: a topic that sets max_message_bytes
// raises (or tightens) its OWN ceiling above (or below) the node default; an unset topic
// falls back to the node default. io::effective_max is the resolution rule.
plexus::topic_qos frames_qos()
{
    plexus::topic_qos qos{};
    qos.max_message_bytes = k_message_16mb; // an explicit per-topic ceiling for this topic
    return qos;
}

void print_knobs(const plexus::topic_qos &frames)
{
    std::cout << "shipped node default : " << (pio::global_default_max_message_bytes >> 20)
              << " MiB\n";
    std::cout << "configured ceiling   : " << (k_node_ceiling >> 20) << " MiB\n";
    std::cout << "reassembly budget    : " << (k_reassembly_budget >> 20) << " MiB\n";
    std::cout << "\"frames\" effective max: "
              << (pio::effective_max(frames, k_node_ceiling) >> 20)
              << " MiB (per-topic override resolved by io::effective_max)\n";
}

// The 16 MB single message: at the raised ceiling and budget it round-trips byte-equal.
bool round_trip_16mb(::asio::io_context &io, plexus::publisher<> &pub, const std::vector<std::byte> &received)
{
    const auto frame = make_payload(k_message_16mb);
    pub.publish(std::span<const std::byte>{frame});
    pump_until(io, [&]
               { return received.size() == k_message_16mb; });

    const bool frame_ok = equal_bytes(received, frame);
    std::cout << "\n16 MB \"frames\" round-trip: received " << received.size()
              << " bytes, byte-identical=" << std::boolalpha << frame_ok << '\n';
    return frame_ok;
}

// A message past the ceiling: 18 MiB exceeds the 16 MiB receive ceiling, so the
// subscriber's reassembler refuses it (payload_too_large) and it is never delivered.
void publish_oversize(::asio::io_context &io, plexus::publisher<> &pub)
{
    const auto oversize = make_payload(18u * 1024u * 1024u);
    pub.publish(std::span<const std::byte>{oversize});
    pump_until(
        io, []
        { return false; }, std::chrono::seconds{1}); // grace window for a (non-)delivery
}

int exchange(::asio::io_context &io, node_t &pub_node, node_t &sub_node)
{
    std::vector<std::byte> frames_received;
    int oversize_received = 0;
    plexus::subscriber<> frames_sub{sub_node, "frames",
                                    [&](std::span<const std::byte> bytes, const pio::message_info &)
                                    { frames_received.assign(bytes.begin(), bytes.end()); }};
    plexus::subscriber<> oversize_sub{sub_node, "oversize",
                                      [&](std::span<const std::byte>, const pio::message_info &)
                                      { ++oversize_received; }};
    plexus::publisher<> frames_pub{pub_node, "frames", frames_qos()};
    plexus::publisher<> oversize_pub{pub_node, "oversize"};

    // Let the eager dialer establish the session and both demands settle before publishing.
    pump_until(io, []
               { return false; }, std::chrono::seconds{1});
    print_knobs(frames_qos());

    const bool frame_ok = round_trip_16mb(io, frames_pub, frames_received);
    publish_oversize(io, oversize_pub);
    std::cout << "18 MiB oversize publish : deliveries=" << oversize_received
              << " (0 == refused above the ceiling)\n";
    return (frame_ok && oversize_received == 0) ? 0 : 1;
}

}

int main()
{
    ::asio::io_context io;
    auto pub_transport = make_transport(io);
    auto sub_transport = make_transport(io);

    // One shared table: each node advertises its own card and browses the other's, so a
    // single process converges the link with no external discovery.
    plexus::discovery::static_discovery disc{{}};

    node_t pub_node{io, disc, "size-envelope-publisher", pub_transport,
                    node_opts("size-envelope-publisher", /*eager=*/false, 0x5152E1)};
    node_t sub_node{io, disc, "size-envelope-subscriber", sub_transport,
                    node_opts("size-envelope-subscriber", /*eager=*/true, 0x5152E2)};
    pub_node.listen({"tcp", "127.0.0.1:55810"});
    sub_node.listen({"tcp", "127.0.0.1:55811"});
    return exchange(io, pub_node, sub_node);
}
