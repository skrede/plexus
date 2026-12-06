// Typed pub/sub — the subscriber half. Discovers the publisher over native multicast
// discovery and prints each decoded reading that arrives on "telemetry". The in-file
// codec is identical to the publisher's. Run alongside typed_pubsub_pub.

#include "plexus/node.h"
#include "plexus/expected.h"
#include "plexus/subscriber.h"
#include "plexus/typed_codec.h"
#include "plexus/node_options.h"

#include "plexus/discovery/multicast_discovery.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/udp_multicast_socket.h"

#include <asio/io_context.hpp>

#include <asio/ip/address_v4.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <optional>
#include <system_error>

struct reading
{
    std::uint32_t sensor{};
    std::uint32_t value{};
};

struct reading_codec
{
    using value_type = reading;

    plexus::wire_bytes<> encode(const reading &r) const
    {
        auto owner = std::make_shared<std::vector<std::byte>>(8);
        for(int i = 0; i < 4; ++i)
        {
            (*owner)[i]     = static_cast<std::byte>((r.sensor >> (8 * i)) & 0xff);
            (*owner)[4 + i] = static_cast<std::byte>((r.value >> (8 * i)) & 0xff);
        }
        const std::span<const std::byte> view{owner->data(), owner->size()};
        return {view, std::move(owner)};
    }

    plexus::expected<void, std::error_code> decode(std::span<const std::byte> b, reading &out) const
    {
        if(b.size() != 8)
            return plexus::expected<void, std::error_code>{
                plexus::unexpect, std::make_error_code(std::errc::invalid_argument)};
        auto u32 = [&](int o)
        {
            std::uint32_t v = 0;
            for(int i = 0; i < 4; ++i)
                v |= static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(b[o + i])) << (8 * i);
            return v;
        };
        out = {u32(0), u32(4)};
        return {};
    }

    plexus::type_identity type_info() const { return {0x5E4501u, "reading"}; }
};

using node_t = plexus::node<plexus::asio::asio_policy, plexus::asio::asio_transport>;

plexus::node_options subscriber_options()
{
    plexus::node_options opts;
    opts.name         = "telemetry-subscriber";
    opts.dial_eagerly = true;
    opts.reconnect    = plexus::io::reconnect_options{
        std::chrono::milliseconds(200), std::chrono::seconds(5), std::nullopt, std::nullopt};
    opts.redial_seed = 0x5BB5C;
    return opts;
}

int main()
{
    // Flush each line as it is written so a live viewer sees arrivals immediately.
    std::cout.setf(std::ios::unitbuf);
    asio::io_context io;
    plexus::asio::asio_transport transport{io};
    plexus::asio::udp_multicast_socket mc_socket{io, asio::ip::make_address_v4("239.255.0.7"), 7447, 4};
    plexus::discovery::multicast_discovery<plexus::asio::udp_multicast_socket, plexus::asio::asio_policy>
        disc{io, mc_socket};

    const plexus::node_options opts = subscriber_options();
    node_t node{io, disc, "telemetry-subscriber", transport, opts};
    node.listen({"tcp", "0.0.0.0:5575"});

    plexus::subscriber<reading_codec> topic{
        node, "telemetry", [](const reading &r)
        { std::cout << "reading: sensor=" << r.sensor << " value=" << r.value << '\n'; }};

    io.run();
}
