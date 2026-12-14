#ifndef HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_EDGES_H
#define HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_EDGES_H

#include "node_psk_traffic.h"

#include "plexus/node_id.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/log/logger.h"

#include "plexus/testing/inspect.h"

#include <span>
#include <chrono>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <algorithm>
#include <string_view>

namespace node_psk_fixture {

struct edge_log final : plexus::io::observer
{
    std::int32_t rejected;
    std::int32_t connected;
    std::int32_t reconnected;
    std::int32_t disconnected;
    std::int32_t connected_accepted;

    edge_log()
            : rejected(0)
            , connected(0)
            , reconnected(0)
            , disconnected(0)
            , connected_accepted(0)
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind kind) override
    {
        ++connected;
        if(kind == plexus::io::peer_kind::accepted)
            ++connected_accepted;
    }

    void on_peer_reconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++reconnected;
    }

    void on_peer_disconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++disconnected;
    }

    void on_peer_rejected(const plexus::node_id &, std::string_view, plexus::io::handshake_outcome) override
    {
        ++rejected;
    }
};

struct warn_log final : plexus::log::logger
{
    std::vector<std::string> lines;

    warn_log()
            : lines()
    {
    }

    void warn(std::string_view message) override
    {
        lines.emplace_back(message);
    }

    std::int32_t starting_with(std::string_view prefix) const
    {
        return static_cast<std::int32_t>(std::ranges::count_if(lines, [prefix](const std::string &line) { return line.starts_with(prefix); }));
    }
};

template<typename Node>
std::int32_t live_sessions(Node &node)
{
    std::int32_t live = 0;
    plexus::testing::inspect(node).engine().sessions().registry().for_each_connected([&live](const plexus::node_id &, auto &) { ++live; });
    return live;
}

// A topic the pair has not used, so its subscribe crosses whichever session serves the pair now.
template<typename Serving, typename Calling, typename Executor>
bool delivers_fresh(Serving &serving, Calling &calling, Executor &ex)
{
    std::vector<std::byte> got;
    plexus::subscriber<> sub{calling, "psk/fresh", [&got](std::span<const std::byte> bytes) { got.assign(bytes.begin(), bytes.end()); }};
    plexus::publisher<> pub{serving, "psk/fresh"};
    return poll_until(
            ex,
            [&]
            {
                pub.publish(k_marker);
                return std::ranges::equal(got, k_marker);
            },
            std::chrono::milliseconds(1000));
}

}

#endif
