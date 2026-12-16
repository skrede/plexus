#ifndef HPP_GUARD_TESTS_SHM_COMMON_NAMED_RING_H
#define HPP_GUARD_TESTS_SHM_COMMON_NAMED_RING_H

#include "region_names.h"

#include "plexus/native/region_handle.h"
#include "plexus/native/posix_shm_region_broker.h"

#include "plexus/shm/loan_status.h"
#include "plexus/shm/ring_layout.h"
#include "plexus/shm/ring_geometry.h"
#include "plexus/shm/broadcast_ring.h"
#include "plexus/shm/region_broker_concept.h"

#include "plexus/io/congestion.h"
#include "plexus/io/reliability.h"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <cstdint>
#include <cstring>
#include <optional>

namespace plexus::testing {

// The default-geometry ring a forked same-host proof creates over a named control region and its ".s" slab, with the
// test publisher; both names are removed when it leaves scope.
class named_ring
{
public:
    explicit named_ring(const std::string &control_name)
            : m_broker()
            , m_control()
            , m_slab()
            , m_names(m_control, m_slab)
            , m_ring()
    {
        const shm::ring_geometry geom = shm::ring_geometry_for(std::nullopt);
        REQUIRE(m_broker.create(control_name, shm::control_region_bytes(geom.cell_count), shm::create_options{}, m_control) == shm::region_status::ok);
        REQUIRE(m_broker.create(control_name + ".s", shm::slab_region_bytes(geom.cell_count, geom.slot_capacity), shm::create_options{}, m_slab) == shm::region_status::ok);
        REQUIRE(shm::broadcast_ring::create(m_control.bytes(), m_slab.bytes(), geom.cell_count, geom.slot_capacity, test_publisher(), m_ring) == shm::loan_status::ok);
    }

    named_ring(const named_ring &)            = delete;
    named_ring &operator=(const named_ring &) = delete;

    shm::broadcast_ring &ring() noexcept
    {
        return m_ring;
    }

    void publish(const std::uint32_t &payload)
    {
        shm::broadcast_ring::claim_result claim;
        REQUIRE(m_ring.claim_with_policy(sizeof(payload), io::reliability::reliable, io::congestion::block, claim) == shm::loan_status::ok);
        std::memcpy(claim.slab.data(), &payload, sizeof(payload));
        REQUIRE(m_ring.commit(claim.position, sizeof(payload)) == shm::loan_status::ok);
    }

private:
    // Declared in the order the proofs built them inline, so the ring goes first and the names are removed before the
    // regions unmap.
    native::posix_shm_region_broker m_broker;
    native::region_handle m_control;
    native::region_handle m_slab;
    unlink_on_exit<native::region_handle, native::region_handle> m_names;
    shm::broadcast_ring m_ring;
};

}

#endif
