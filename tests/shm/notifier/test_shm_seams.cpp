#include "plexus/shm/notifier_concept.h"
#include "plexus/shm/region_broker_concept.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

using namespace plexus::shm;

namespace {

struct stub_region_handle
{
    void bind_instance(std::uint64_t) noexcept
    {
    }

    slot_hold hold_slot(std::uint32_t)
    {
        return slot_hold::held;
    }

    void release_slot(std::uint32_t)
    {
    }

    bool slot_held_elsewhere(std::uint32_t) const
    {
        return true;
    }

    slot_hold hold_all_slots()
    {
        return slot_hold::busy;
    }

    void release_all_slots()
    {
    }

    void unlink_name()
    {
    }

    bool mapped = false;
};

struct stub_broker
{
    using region_handle = stub_region_handle;

    region_status create(std::string_view /*name*/, std::size_t /*bytes*/, const create_options & /*opts*/, region_handle &out)
    {
        out.mapped = true;
        return region_status::ok;
    }

    region_status attach(std::string_view /*name*/, region_handle &out)
    {
        out.mapped = true;
        return region_status::ok;
    }

    void set_attach_policy(plexus::detail::move_only_function<bool(std::string_view)> p)
    {
        m_policy = std::move(p);
    }

    plexus::detail::move_only_function<bool(std::string_view)> m_policy;
};

struct stub_notifier
{
    void signal()
    {
        ++signals;
    }

    arm_status arm(std::uint32_t, plexus::detail::move_only_function<void()> drain)
    {
        m_drain = std::move(drain);
        return arm_status::armed;
    }

    void disarm()
    {
        m_drain = nullptr;
    }

    std::uint32_t signals = 0;
    plexus::detail::move_only_function<void()> m_drain;
};

static_assert(region_broker<stub_broker>, "stub_broker must satisfy region_broker");
static_assert(notifier<stub_notifier>, "stub_notifier must satisfy notifier");

}

TEST_CASE("seams: a stub broker satisfies region_broker and round-trips create/attach", "[shm][seams]")
{
    stub_broker broker;
    stub_region_handle h{};

    REQUIRE(broker.create("name", 4096, create_options{}, h) == region_status::ok);
    REQUIRE(h.mapped);

    stub_region_handle h2{};
    REQUIRE(broker.attach("name", h2) == region_status::ok);
    REQUIRE(h2.mapped);

    bool consulted = false;
    broker.set_attach_policy(
            [&](std::string_view)
            {
                consulted = true;
                return true;
            });
    REQUIRE(broker.m_policy);
    REQUIRE(broker.m_policy("name"));
    REQUIRE(consulted);
}

TEST_CASE("seams: a stub notifier satisfies notifier and carries a move-only drain", "[shm][seams]")
{
    stub_notifier n;

    std::uint32_t drained = 0;
    n.arm(0, [&] { ++drained; });
    REQUIRE(n.m_drain);

    n.m_drain();
    REQUIRE(drained == 1);

    n.signal();
    REQUIRE(n.signals == 1);

    n.disarm();
    REQUIRE_FALSE(n.m_drain);
}

TEST_CASE("seams: create_options default to owner-only perms", "[shm][seams]")
{
    const create_options opts{};
    REQUIRE(opts.perms == 0600);
}
