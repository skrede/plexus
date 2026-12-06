#ifndef HPP_GUARD_TESTS_INTEGRATION_SERIAL_TEST_SERIAL_RELISTEN_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_SERIAL_TEST_SERIAL_RELISTEN_COMMON_H

#include "test_serial_common.h"

#include "plexus/node_id.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"

#include "plexus/testing/pump.h"

#include <asio/io_context.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <algorithm>
#include <string_view>

namespace serial_relisten_fixture {

using namespace serial_fixture;

using channel_ptr = std::unique_ptr<pasio::serial_channel>;

inline constexpr std::chrono::seconds k_redelivery_bound{2};
inline constexpr std::chrono::seconds k_return_bound{3};
inline constexpr std::chrono::milliseconds k_quiet{300};

inline pio::endpoint serial_endpoint(const std::string &device)
{
    return {"serial", device + "@115200"};
}

// A frame sent from the far end of the line reaches the listened channel's on_data.
inline bool carries_frame(::asio::io_context &io, pasio::serial_channel &listened, int far_fd)
{
    const auto sent = make_data_frame("relisten", 1);
    std::vector<std::byte> received;
    listened.on_data([&received](std::span<const std::byte> frame) { received.assign(frame.begin(), frame.end()); });
    auto far = adopt_channel(io, far_fd);
    far->send(sent);
    plexus::testing::pump_until(io, [&] { return !received.empty(); }, k_pump_bound);
    listened.on_data([](std::span<const std::byte>) {});
    far->close();
    settle(io);
    return received.size() == sent.size() && std::equal(sent.begin() + wire::header_size, sent.end(), received.begin() + wire::header_size);
}

struct edge_log final : plexus::io::observer
{
    std::int32_t connected;
    std::int32_t disconnected;

    edge_log()
            : connected(0)
            , disconnected(0)
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++connected;
    }

    void on_peer_disconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++disconnected;
    }
};

}

#endif
