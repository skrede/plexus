// Bytes request/response — the client half. Discovers the server, calls "uppercase"
// with a line of bytes, prints the reply or the error code, then stops. Run alongside
// bytes_reqres_server.

#include "plexus/node.h"
#include "plexus/caller.h"
#include "plexus/expected.h"
#include "plexus/call_error.h"
#include "plexus/node_options.h"

#include "plexus/discovery/multicast_discovery.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/udp_multicast_socket.h"

#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>

#include <asio/ip/address_v4.hpp>

#include <span>
#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <optional>

using node_t = plexus::node<plexus::asio::asio_policy, plexus::asio::asio_transport>;

plexus::node_options client_options()
{
    plexus::node_options opts;
    opts.name         = "uppercase-client";
    opts.dial_eagerly = true;
    opts.reconnect    = plexus::io::reconnect_options{
        std::chrono::milliseconds(200), std::chrono::seconds(5), std::nullopt, std::nullopt};
    opts.redial_seed = 0xC11E7;
    return opts;
}

void print_reply(const plexus::reply &r)
{
    std::cout << "reply: " << std::string{reinterpret_cast<const char *>(r.bytes.data()), r.bytes.size()}
              << '\n';
}

// Retry once a second until a provider is discovered and answers (no_provider while
// discovery converges is expected, so re-arm; any reply or transformed error is terminal).
void call_until_answered(plexus::caller<> &uppercase, const std::string &request, asio::steady_timer &retry, asio::io_context &io)
{
    const std::span<const std::byte> bytes{reinterpret_cast<const std::byte *>(request.data()), request.size()};
    uppercase.call(bytes,
                   [&uppercase, &request, &retry, &io](plexus::expected<plexus::reply, std::error_code> r)
                   {
                       if(r)
                       {
                           print_reply(*r);
                           io.stop();
                       }
                       else if(r.error() == plexus::call_errc::no_provider)
                       {
                           retry.expires_after(std::chrono::seconds(1));
                           retry.async_wait([&uppercase, &request, &retry, &io](auto)
                                            { call_until_answered(uppercase, request, retry, io); });
                       }
                       else
                       {
                           std::cout << "error: " << r.error().message() << '\n';
                           io.stop();
                       }
                   });
}

int main()
{
    // Flush each line as it is written so a live viewer sees replies immediately.
    std::cout.setf(std::ios::unitbuf);
    asio::io_context io;
    plexus::asio::asio_transport transport{io};
    plexus::asio::udp_multicast_socket mc_socket{io, asio::ip::make_address_v4("239.255.0.7"), 7447, 4};
    plexus::discovery::multicast_discovery<plexus::asio::udp_multicast_socket, plexus::asio::asio_policy>
        disc{io, mc_socket};

    const plexus::node_options opts = client_options();
    node_t node{io, disc, "uppercase-client", transport, opts};
    node.listen({"tcp", "0.0.0.0:5573"});

    plexus::caller<> uppercase{node, "uppercase"};
    const std::string request = "hello, plexus";
    asio::steady_timer retry{io};
    call_until_answered(uppercase, request, retry, io);

    io.run();
}
