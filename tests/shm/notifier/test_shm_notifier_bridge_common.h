#ifndef HPP_GUARD_TESTS_SHM_NOTIFIER_TEST_SHM_NOTIFIER_BRIDGE_COMMON_H
#define HPP_GUARD_TESTS_SHM_NOTIFIER_TEST_SHM_NOTIFIER_BRIDGE_COMMON_H

#include "plexus/asio/shm/linux/ring_notifier.h"

#include "plexus/shm/shm_channel.h"
#include "plexus/shm/shm_slot_owner.h"

#include "plexus/wire_bytes.h"

#include "plexus/asio/io_context_verbs.h"

#include <asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>

namespace plexus::testing {

// The bridge needs only the io_context executor verbs: it posts the drain through Policy::post, the on_data-posted
// model, with no serialized executor wrapper.
struct bridge_policy : plexus::asio::io_context_verbs
{
};

using ring_bridge    = plexus::asio::shm::ring_notifier<bridge_policy>;
using bridge_channel = plexus::shm::shm_channel<ring_bridge>;

// The arm()'d drain runs on a posted reactor turn, the registry's drain-this-channel callback shape; it copies the
// delivered value into got and raises seen.
inline void arm_value_drain(ring_bridge &bridge, bridge_channel &channel, std::uint32_t &got, std::atomic<std::uint32_t> &seen)
{
    bridge.arm(*channel.engage_subscriber(),
               [&channel, &got, &seen]
               {
                   bridge_channel::deliver_fn deliver = [&got, &seen](plexus::wire_bytes<plexus::shm::shm_slot_owner> wb)
                   {
                       std::memcpy(&got, wb.data(), sizeof(got));
                       seen.store(1u, std::memory_order_release);
                   };
                   channel.drain(deliver);
               });
}

// Drives only the user's reactor until the drain lands, within a bound so a missed wake surfaces as a failure, never a
// hang.
inline void run_until_seen(::asio::io_context &io, const std::atomic<std::uint32_t> &seen)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while(seen.load(std::memory_order_acquire) == 0 && std::chrono::steady_clock::now() < deadline)
        io.run_for(std::chrono::milliseconds(20));
}

}

#endif
