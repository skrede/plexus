#include "plexus/native/region_handle.h"

#include "plexus/native/detail/posix_slot_lock.h"

#include <unistd.h>

#include <sys/mman.h>

#include <utility>

namespace plexus::native {

region_handle::region_handle() noexcept
        : m_fd(-1)
        , m_base(nullptr)
        , m_name()
        , m_length(0)
        , m_sidecar()
{
}

region_handle::region_handle(int fd, void *base, std::size_t length, std::string name) noexcept
        : m_fd(fd)
        , m_base(base)
        , m_name(std::move(name))
        , m_length(length)
        , m_sidecar()
{
}

region_handle::region_handle(region_handle &&other) noexcept
        : m_fd(std::exchange(other.m_fd, -1))
        , m_base(std::exchange(other.m_base, nullptr))
        , m_name(std::move(other.m_name))
        , m_length(std::exchange(other.m_length, std::size_t{0}))
        , m_sidecar(std::exchange(other.m_sidecar, detail::sidecar_lock_file{}))
{
}

region_handle &region_handle::operator=(region_handle &&other) noexcept
{
    if(this == &other)
        return *this;

    reclaim();

    m_fd      = std::exchange(other.m_fd, -1);
    m_base    = std::exchange(other.m_base, nullptr);
    m_name    = std::move(other.m_name);
    m_length  = std::exchange(other.m_length, std::size_t{0});
    m_sidecar = std::exchange(other.m_sidecar, detail::sidecar_lock_file{});
    return *this;
}

region_handle::~region_handle()
{
    reclaim();
}

void region_handle::reclaim() noexcept
{
    if(m_base != nullptr)
        ::munmap(m_base, m_length);
    if(m_fd >= 0)
        ::close(m_fd);
    detail::close_sidecar(m_sidecar, m_name);

    m_base   = nullptr;
    m_fd     = -1;
    m_length = 0;
}

std::span<std::byte> region_handle::bytes() const
{
    return {static_cast<std::byte *>(m_base), m_length};
}

std::size_t region_handle::size() const noexcept
{
    return m_length;
}

plexus::shm::slot_hold region_handle::hold_slot(std::uint32_t slot) noexcept
{
    if(m_fd < 0 || m_sidecar.instance == 0)
        return plexus::shm::slot_hold::failed;
    return detail::hold_slot_lock(m_fd, m_sidecar, m_name, slot);
}

void region_handle::release_slot(std::uint32_t slot) noexcept
{
    if(m_fd >= 0)
        detail::release_slot_lock(m_fd, m_sidecar, slot);
}

bool region_handle::slot_held_elsewhere(std::uint32_t slot) const noexcept
{
    return m_fd < 0 || m_sidecar.instance == 0 || detail::slot_locked_elsewhere(m_fd, m_sidecar, m_name, slot);
}

plexus::shm::slot_hold region_handle::hold_all_slots() noexcept
{
    if(m_fd < 0 || m_sidecar.instance == 0)
        return plexus::shm::slot_hold::failed;
    return detail::hold_all_slot_locks(m_fd, m_sidecar, m_name);
}

void region_handle::release_all_slots() noexcept
{
    if(m_fd >= 0)
        detail::release_all_slot_locks(m_fd, m_sidecar);
}

// Another instance's slots live in another lock domain, so the earlier instance's lock file is closed first.
void region_handle::bind_instance(std::uint64_t instance) noexcept
{
    if(instance == m_sidecar.instance)
        return;
    detail::close_sidecar(m_sidecar, m_name);
    m_sidecar.instance = instance;
}

void region_handle::unlink_name() noexcept
{
    if(m_name.empty())
        return;
    ::shm_unlink(m_name.c_str());
    if(m_sidecar.fd >= 0)
        detail::unlink_sidecar(m_name, m_sidecar.instance);
}

}
