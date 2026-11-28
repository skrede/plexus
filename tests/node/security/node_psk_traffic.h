#ifndef HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_TRAFFIC_H
#define HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_TRAFFIC_H

#include "plexus/caller.h"
#include "plexus/procedure.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"

#include "plexus/wire/rpc_status.h"

#include <span>
#include <array>
#include <chrono>
#include <vector>
#include <cstddef>
#include <algorithm>

namespace node_psk_fixture {

inline constexpr std::chrono::milliseconds k_poll_deadline{5000};

inline constexpr std::array<std::byte, 32> k_marker = []
{
    std::array<std::byte, 32> marker{};
    for(std::size_t i = 0; i < marker.size(); ++i)
        marker[i] = static_cast<std::byte>(0xA7u ^ (i * 29u));
    return marker;
}();

template<typename Executor, typename Done>
bool poll_until(Executor &ex, Done done, std::chrono::milliseconds bound = k_poll_deadline)
{
    const auto until = std::chrono::steady_clock::now() + bound;
    while(!done() && std::chrono::steady_clock::now() < until)
    {
        if constexpr(requires { ex.poll(); })
        {
            ex.restart();
            ex.poll();
        }
        else
            ex.drain();
    }
    return done();
}

template<typename Serving, typename Calling, typename Executor>
bool delivers_marker(Serving &serving, Calling &calling, Executor &ex)
{
    std::vector<std::byte> got;
    plexus::subscriber<> sub{calling, "psk/topic", [&got](std::span<const std::byte> bytes) { got.assign(bytes.begin(), bytes.end()); }};
    plexus::publisher<> pub{serving, "psk/topic"};
    return poll_until(ex,
                      [&]
                      {
                          pub.publish(k_marker);
                          return std::ranges::equal(got, k_marker);
                      });
}

// A call made before the caller resolves its provider completes with an error, so it is made again until one returns.
template<typename Serving, typename Calling, typename Executor>
bool echoes_marker(Serving &serving, Calling &calling, Executor &ex)
{
    std::vector<std::byte> echoed;
    bool pending = false;
    plexus::procedure<> echo{serving, "psk/echo", [](std::span<const std::byte> param, plexus::procedure<>::reply_fn &reply) { reply(plexus::wire::rpc_status::success, param); }};
    plexus::caller<> call{calling, "psk/echo"};
    const auto complete = [&](const auto &r)
    {
        pending = false;
        if(r)
            echoed.assign(r.value().bytes.begin(), r.value().bytes.end());
    };
    return poll_until(ex,
                      [&]
                      {
                          if(!pending && echoed.empty())
                          {
                              pending = true;
                              call.call(k_marker, complete);
                          }
                          return std::ranges::equal(echoed, k_marker);
                      });
}

}

#endif
