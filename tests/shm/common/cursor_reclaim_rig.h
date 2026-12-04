#ifndef HPP_GUARD_TESTS_SHM_COMMON_CURSOR_RECLAIM_RIG_H
#define HPP_GUARD_TESTS_SHM_COMMON_CURSOR_RECLAIM_RIG_H

#include "region_names.h"
#include "noop_notifier.h"

#include "plexus/shm/loan_status.h"
#include "plexus/shm/shm_channel.h"
#include "plexus/shm/broadcast_ring.h"
#include "plexus/shm/shm_slot_owner.h"
#include "plexus/shm/shm_acquire_result.h"
#include "plexus/shm/shm_topic_registry.h"

#include "plexus/native/shm_region_broker.h"

#include "plexus/io/congestion.h"
#include "plexus/io/reliability.h"

#include "plexus/testing/platform.h"

#include "plexus/node_id.h"
#include "plexus/wire_bytes.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <atomic>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace plexus::testing::cursor_reclaim {

using broker_type   = plexus::native::shm_region_broker;
using registry_type = shm::shm_topic_registry<broker_type, noop_notifier>;

inline std::string fresh_fqn(const char *tag)
{
    return std::string("cursor_reclaim.") + tag + "." + std::to_string(process_id());
}

// One process's registry on the ring, sending reliable and blocking.
struct participant
{
    participant(broker_type &broker, std::string topic)
            : reg(broker, io::reliability::reliable, io::congestion::block)
            , fqn(std::move(topic))
    {
    }

    shm::acquire_result acquire(shm::ring_role role)
    {
        return reg.acquire(fqn, shm::ring_direction::request, node_id{}, role, 64);
    }

    shm::loan_status send()
    {
        const std::array<std::byte, 8> payload{};
        return reg.channel_for(fqn, shm::ring_direction::request, node_id{})->send(payload);
    }

    void drain()
    {
        registry_type::deliver_fn discard = [](wire_bytes<shm::shm_slot_owner>) {};
        reg.channel_for(fqn, shm::ring_direction::request, node_id{})->drain(discard);
    }

    registry_type reg;
    std::string fqn;
};

// The ring as a reader process maps it, through its own region handles.
struct ring_view
{
    ring_view(broker_type &broker, const std::string &fqn)
            : control()
            , slab()
            , ring()
    {
        const std::string name = region_name(fqn, node_id{});
        REQUIRE(broker.attach(name, control) == shm::region_status::ok);
        REQUIRE(broker.attach(name + ".s", slab) == shm::region_status::ok);
        REQUIRE(shm::broadcast_ring::attach(control.bytes(), slab.bytes(), node_id{}, ring) == shm::loan_status::ok);
        control.bind_instance(ring.header().identity.load(std::memory_order_relaxed));
    }

    std::uint32_t active(std::uint32_t index)
    {
        return ring.header().cursors[index].active.load(std::memory_order_acquire);
    }

    broker_type::region_handle control;
    broker_type::region_handle slab;
    shm::broadcast_ring ring;
};

}

#endif
