#include "plexus/native/shm_error.h"
#include "plexus/native/win_region_handle.h"
#include "plexus/native/win_shm_region_broker.h"

#include "plexus/native/detail/win_shm_status.h"
#include "plexus/native/detail/win_slot_mutex.h"

#include "plexus/shm/slot_liveness.h"
#include "plexus/shm/region_broker_concept.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <windows.h>
// sddl.h requires windows.h to have been included before it.
#include <sddl.h>

#include <string>
#include <cstddef>
#include <cstdint>

namespace {

using plexus::shm::slot_hold;
using plexus::native::shm_error;
using plexus::shm::region_status;
using plexus::native::win_region_handle;
using plexus::native::win_shm_region_broker;
using plexus::native::detail::close_slot_mutex;
using plexus::native::detail::create_slot_mutex;
using plexus::native::detail::slot_mutex_exists;
using plexus::native::detail::sanitize_region_name;

BOOL WINAPI refuse_descriptor(LPCWSTR, DWORD, PSECURITY_DESCRIPTOR *, PULONG)
{
    ::SetLastError(ERROR_NOT_ENOUGH_MEMORY);
    return FALSE;
}

// The executable's import address table entry that holds `target`, or null. The library is linked statically, so its
// every call to an imported function goes through this table (Microsoft PE Format, "Import Address Table").
void **import_slot(void *target)
{
    auto *const base    = reinterpret_cast<std::byte *>(::GetModuleHandleW(nullptr));
    const auto *dos     = reinterpret_cast<const IMAGE_DOS_HEADER *>(base);
    const auto *nt      = reinterpret_cast<const IMAGE_NT_HEADERS *>(base + dos->e_lfanew);
    const DWORD imports = nt->OptionalHeader.DataDirectory[IMAGE_DIRECTORY_ENTRY_IMPORT].VirtualAddress;
    for(auto *module = reinterpret_cast<const IMAGE_IMPORT_DESCRIPTOR *>(base + imports); module->Name != 0; ++module)
    {
        for(auto *entry = reinterpret_cast<IMAGE_THUNK_DATA *>(base + module->FirstThunk); entry->u1.Function != 0; ++entry)
        {
            if(entry->u1.Function == reinterpret_cast<std::uintptr_t>(target))
                return reinterpret_cast<void **>(&entry->u1.Function);
        }
    }
    return nullptr;
}

// While it lives, the executable's import of the descriptor conversion fails as an exhausted allocation would.
class refused_descriptor
{
public:
    refused_descriptor()
            : m_slot(import_slot(reinterpret_cast<void *>(&::ConvertStringSecurityDescriptorToSecurityDescriptorW)))
            , m_original(m_slot != nullptr ? *m_slot : nullptr)
    {
        REQUIRE(m_slot != nullptr);
        write(reinterpret_cast<void *>(&refuse_descriptor));
    }

    ~refused_descriptor()
    {
        write(m_original);
    }

    refused_descriptor(const refused_descriptor &)            = delete;
    refused_descriptor &operator=(const refused_descriptor &) = delete;

private:
    void **m_slot;
    void *m_original;

    void write(void *function) noexcept
    {
        DWORD previous = 0;
        ::VirtualProtect(m_slot, sizeof(void *), PAGE_READWRITE, &previous);
        *m_slot = function;
        ::VirtualProtect(m_slot, sizeof(void *), previous, &previous);
    }
};

std::string unique_name(const char *tag)
{
    return std::string("owner_only.") + tag + "." + std::to_string(plexus::testing::process_id());
}

}

TEST_CASE("owner_only a region whose owner-only descriptor cannot be built is not created", "[shm][owner_only]")
{
    const std::string name = unique_name("region");
    win_shm_region_broker broker;
    win_region_handle region;
    {
        const refused_descriptor refused;
        CHECK(broker.create(name, 4096, {}, region) == region_status::no_space);
    }
    CHECK_FALSE(region.valid());
    win_region_handle attached;
    CHECK(broker.attach(name, attached) == region_status::not_found);
    CHECK(broker.create(name, 4096, {}, region) == region_status::ok);
}

TEST_CASE("owner_only a slot whose owner-only descriptor cannot be built is not held", "[shm][owner_only]")
{
    std::string canonical;
    REQUIRE(sanitize_region_name(unique_name("slot"), canonical) == shm_error::ok);
    void *mutex = nullptr;
    {
        const refused_descriptor refused;
        CHECK(create_slot_mutex(canonical, 1, 0, mutex) == slot_hold::failed);
    }
    CHECK(mutex == nullptr);
    CHECK_FALSE(slot_mutex_exists(canonical, 1, 0));
    CHECK(create_slot_mutex(canonical, 1, 0, mutex) == slot_hold::held);
    close_slot_mutex(mutex);
}
