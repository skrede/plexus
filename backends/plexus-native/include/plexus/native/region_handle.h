#ifndef HPP_GUARD_PLEXUS_NATIVE_REGION_HANDLE_H
#define HPP_GUARD_PLEXUS_NATIVE_REGION_HANDLE_H

#include "plexus/native/detail/posix_slot_lock.h"

#include "plexus/shm/slot_liveness.h"

#include <span>
#include <string>
#include <cstddef>
#include <cstdint>

namespace plexus::native {

class posix_shm_region_broker;

// A handle never removes its name; unlink_name does, leaving the mapping valid. The base is page-aligned, hence
// 8-aligned for the ring mapped over it. Slot holds are keyed by the bound ring instance: open-file-description locks
// on the region's descriptor, or on the instance's lock file where shared-memory descriptors take no record lock, so
// two handles are two holders even in one process.
class region_handle
{
public:
    region_handle() noexcept;
    ~region_handle();

    region_handle(const region_handle &)            = delete;
    region_handle &operator=(const region_handle &) = delete;

    region_handle(region_handle &&other) noexcept;
    region_handle &operator=(region_handle &&other) noexcept;

    std::span<std::byte> bytes() const;

    std::size_t size() const noexcept;

    bool valid() const noexcept
    {
        return m_base != nullptr;
    }

    plexus::shm::slot_hold hold_slot(std::uint32_t slot) noexcept;

    void release_slot(std::uint32_t slot) noexcept;

    bool slot_held_elsewhere(std::uint32_t slot) const noexcept;

    plexus::shm::slot_hold hold_all_slots() noexcept;

    void release_all_slots() noexcept;

    void bind_instance(std::uint64_t instance) noexcept;

    // The name goes before its guard: the sidecar lock file is removed after the name, while its lock is still held, so no
    // other remover can act on the name from a lock file that is gone.
    void unlink_name() noexcept;

private:
    friend class posix_shm_region_broker;

    int m_fd;
    void *m_base;
    std::string m_name;
    std::size_t m_length;
    mutable detail::sidecar_lock_file m_sidecar;

    region_handle(int fd, void *base, std::size_t length, std::string name) noexcept;

    // Idempotent: a second call does nothing.
    void reclaim() noexcept;
};

}

#endif
