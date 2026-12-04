#ifndef HPP_GUARD_PLEXUS_SHM_DETAIL_SHM_TOPIC_JOIN_H
#define HPP_GUARD_PLEXUS_SHM_DETAIL_SHM_TOPIC_JOIN_H

#include "plexus/shm/detail/shm_ring_names.h"
#include "plexus/shm/detail/shm_ring_lifetime.h"

#include "plexus/shm/loan_status.h"
#include "plexus/shm/ring_header.h"
#include "plexus/shm/ring_layout.h"
#include "plexus/shm/ring_geometry.h"
#include "plexus/shm/broadcast_ring.h"
#include "plexus/shm/shm_acquire_result.h"
#include "plexus/shm/region_broker_concept.h"

#include "plexus/node_id.h"

#include <string>
#include <cstdint>

namespace plexus::shm::detail {

// Its proof is topic_mint's magic re-check under the creator slot, which only that slot's holder may pass, not the
// fresh-attach identity proof every remover in ring_names takes.
template<typename Broker>
bool remove_leftover_slab(Broker &broker, const std::string &slab_name)
{
    typename Broker::region_handle leftover;
    if(broker.attach(slab_name, leftover) != shm::region_status::ok)
        return false;
    leftover.unlink_name();
    return true;
}

// Under the creator slot topic_mint's re-check proved, a slab already under the name is a leftover, replaced once.
template<typename Broker, typename Entry>
shm::region_status topic_create_slab(Broker &broker, Entry &e, const std::string &slab_name, std::uint64_t ask)
{
    const shm::region_status cs = broker.create(slab_name, ask, shm::create_options{}, e.slab);
    if(cs != shm::region_status::already_exists || !remove_leftover_slab(broker, slab_name))
        return cs;
    return broker.create(slab_name, ask, shm::create_options{}, e.slab);
}

// The creator path, under the creator slot of a control region it just created: a slab left behind under the name is
// replaced and a fresh ring stamped. A slab name it cannot replace is a transient join; the OS-allocator leg of the
// fail-closed gate names the OS bound on any other slab-create failure.
template<typename Broker, typename Entry>
shm::acquire_result topic_mint(Broker &broker, shm::acquire_failure &failure, Entry &e, const std::string &slab_name, const shm::ring_geometry &geom, const node_id &publisher,
                               std::uint64_t consumer_capacity)
{
    // Only a holder of the creator slot moves the magic off 0, and every name removal follows a retired stamp, so 0 read
    // under the creator slot proves the control name still maps this region.
    if(ring_names::magic_of(e.control.bytes()) != 0)
    {
        failure = shm::acquire_failure{shm::acquire_bound::transient_join};
        return shm::acquire_result::failed;
    }
    const std::uint64_t ask = shm::slab_region_bytes(geom.cell_count, geom.slot_capacity);
    if(const shm::region_status cs = topic_create_slab(broker, e, slab_name, ask); cs != shm::region_status::ok)
    {
        const bool taken = cs == shm::region_status::already_exists;
        failure          = shm::acquire_failure{taken ? shm::acquire_bound::transient_join : shm::acquire_bound::os_allocator, ask, 0, cs};
        return shm::acquire_result::failed;
    }
    if(shm::broadcast_ring::create(e.control.bytes(), e.slab.bytes(), geom.cell_count, geom.slot_capacity, publisher, e.ring, consumer_capacity) != shm::loan_status::ok)
        return shm::acquire_result::failed;
    return shm::acquire_result::created;
}

// The bound a ring attach failed on, or none when the ring attached.
inline shm::acquire_bound ring_attach_bound(shm::loan_status status) noexcept
{
    switch(status)
    {
        case shm::loan_status::ok:
            return shm::acquire_bound::none;
        case shm::loan_status::unstamped:
        case shm::loan_status::retired:
            return shm::acquire_bound::transient_join;
        default:
            return shm::acquire_bound::incompatible;
    }
}

// The consumer path: maps the publisher's regions and re-reads the geometry from the control header. A slab missing
// beside a live control region, or a header not stamped yet, is a creator still minting, and a retired header a ring
// whose names are going: both a transient join. A retired ring whose holder died before removing its names is removed
// on the way, once the name is proven to map it. A header another publisher owns is incompatible. A missing control
// region is an absent ring.
template<typename Broker, typename Entry>
shm::acquire_result topic_join(Broker &broker, shm::acquire_failure &failure, Entry &e, const std::string &ctrl_name, const std::string &slab_name, const node_id &publisher)
{
    const auto fail = [&failure](shm::acquire_bound bound, shm::region_status status = shm::region_status::ok)
    {
        failure = shm::acquire_failure{bound, 0, 0, status};
        return shm::acquire_result::failed;
    };
    if(const shm::region_status cs = broker.attach(ctrl_name, e.control); cs != shm::region_status::ok)
        return fail(cs == shm::region_status::not_found ? shm::acquire_bound::not_found : shm::acquire_bound::os_allocator, cs);
    if(ring_names::magic_of(e.control.bytes()) == shm::k_ring_retired)
    {
        ring_lifetime::remove_retired(broker, e, ctrl_name);
        return fail(shm::acquire_bound::transient_join);
    }
    if(const shm::region_status ss = broker.attach(slab_name, e.slab); ss != shm::region_status::ok)
        return fail(ss == shm::region_status::not_found ? shm::acquire_bound::transient_join : shm::acquire_bound::os_allocator, ss);
    const shm::acquire_bound bound = ring_attach_bound(shm::broadcast_ring::attach(e.control.bytes(), e.slab.bytes(), publisher, e.ring));
    if(bound != shm::acquire_bound::none)
        return fail(bound);
    ring_lifetime::key_slots(e);
    return shm::acquire_result::attached;
}

}

#endif
