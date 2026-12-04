#ifndef HPP_GUARD_PLEXUS_SHM_RING_HEADER_H
#define HPP_GUARD_PLEXUS_SHM_RING_HEADER_H

#include "plexus/node_id.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace plexus::shm {

// A cross-process layout constant: every process and build mapping the region must agree on it, so it is a literal and
// never the std destructive-interference hint, whose value varies with the compiler version and -mtune/-mcpu flags.
inline constexpr std::size_t k_cache_line = 64;

// A fixed bound keeps the in-region cursor array, and so every in-region struct, pointer-free, standard-layout and the
// same in every process.
inline constexpr std::size_t k_max_consumers = 16;

// Magic + version word stamped by the creator into the control header and re-validated by an attacher before it trusts
// any other header field. It versions the slot-lock protocol beside the layout: a mismatch means the region is foreign,
// or a build whose layout or slot locks differ.
inline constexpr std::uint64_t k_ring_magic = 0x50'4c'58'52'4e'47'38'00ull; // "PLXRNG8\0"

// The retired stamp: the ring's names are being removed, so a joiner must not adopt it.
inline constexpr std::uint64_t k_ring_retired = 0x50'4c'58'52'45'54'49'52ull; // "PLXRETIR"

// The cursor word of a slot that no claim holds.
inline constexpr std::uint64_t k_cursor_idle = UINT64_MAX;

// A cursor word with this bit set holds no read position; a read position counts messages and stays far below it.
inline constexpr std::uint64_t k_cursor_unplaced = std::uint64_t{1} << 63;

// The word of a claim not yet placed or read, which a placement swaps for its position.
constexpr std::uint64_t cursor_waiting(std::uint32_t generation) noexcept
{
    return k_cursor_unplaced | generation;
}

constexpr bool cursor_holds_position(std::uint64_t word) noexcept
{
    return (word & k_cursor_unplaced) == 0;
}

// The 3-state encoding of each cursor slot's park word (a SEPARATE atom from
// notify_generation: the generation says WHAT to drain, the park word says WHETHER
// that cursor's waiter is asleep). The waiter blocks on its own word while it reads
// PARKED, and a producer wakes it only on a PARKED -> NOTIFIED exchange, so a
// spinning (EMPTY) waiter costs the producer no wake syscall. A created header
// starts every word EMPTY, so it parks nobody.
// (Reference: the Rust standard library's futex thread parker, EMPTY/PARKED/NOTIFIED.)
inline constexpr std::uint32_t k_park_empty    = 0;
inline constexpr std::uint32_t k_park_parked   = 1;
inline constexpr std::uint32_t k_park_notified = 2;

#if defined(_MSC_VER)
    #pragma warning(push)
    // The alignas on these cross-process control structs is deliberate cache-line isolation;
    // the padding MSVC warns about under /W4 is the intended layout, not an accident.
    #pragma warning(disable : 4324)
#endif

// `position` holds the read position, or, with bit 63 set, none: k_cursor_idle for a free slot, or the waiting word of
// a claim not yet placed. A placement swaps exactly its claim's waiting word, so a released or re-claimed slot is not
// placed for its new holder. `active` marks a registered slot. `waiter_tag` names the waiter's own doorbell where the
// platform wakes through a named kernel object instead of a futex. `generation` advances on every claim.
struct alignas(k_cache_line) cursor_t
{
    std::atomic<std::uint64_t> position;
    std::atomic<std::uint32_t> active;
    std::atomic<std::uint32_t> waiter_tag;
    std::atomic<std::uint32_t> generation;
};

// Written in place at the front of the control region, which the cells follow. The payload slab is a separate region,
// so its base is page-aligned and every slot base, at i * slot_capacity, stays 8-aligned for the codec's zero-copy
// alias.
struct control_header_t
{
    alignas(k_cache_line) std::atomic<std::uint64_t> enqueue_pos;

    alignas(k_cache_line) std::atomic<std::uint64_t> magic;
    std::uint64_t cell_count;    // power of two
    std::uint64_t slot_capacity; // multiple of 8
    std::uint64_t mask;          // cell_count - 1

    // The ring's logical consumer bound, in [1, k_max_consumers] over the fixed cursor array: the depth strictly
    // exceeds it (the reclaim headroom), and the cursor verbs scan only this many cursors.
    std::uint64_t consumer_capacity;

    // The region sizes exactly as the creator's broker mapped them and the publishing node's id, so an attacher
    // checks the regions it mapped and the ring's owner before trusting any size it computes from the header.
    // identity is the ring's non-zero random stamp, given before its creator's first slot call: it tells this ring from
    // another created under its name and keys the ring's slot locks.
    std::uint64_t control_bytes;
    std::uint64_t slab_bytes;
    node_id publisher;
    std::atomic<std::uint64_t> identity;

    alignas(k_cache_line) cursor_t cursors[k_max_consumers];

    // Any producer bumps it after publishing; a waiter snapshots it before it drains and re-checks it after storing
    // PARKED, so a bump between the drain and the block keeps the waiter awake.
    alignas(k_cache_line) std::atomic<std::uint32_t> notify_generation;

    // One park word per cursor slot, packed on ONE line apart from the cursors: a
    // waiter writes its word only when it parks or unparks, so the producer's wake
    // gate reads a single clean line however busy the consumers' cursor lines are.
    alignas(k_cache_line) std::atomic<std::uint32_t> park[k_max_consumers];

    // The largest (index + 1) any cursor registration has claimed, which bounds the reliable-reclaim scan. It only
    // grows, so a stale registered cursor stays below it and the scan never misses one.
    alignas(k_cache_line) std::atomic<std::uint32_t> high_water;

    constexpr std::size_t cursor_region_capacity() const noexcept
    {
        return static_cast<std::size_t>(consumer_capacity);
    }
};

#if defined(_MSC_VER)
    #pragma warning(pop)
#endif

// A non-lock-free atomic would route through a process-local lock table, so two processes mapping the region would not
// synchronize. The in-region structs must be standard-layout for a header written in place at a fixed offset to be
// well-defined across address spaces.
static_assert(std::atomic<std::uint64_t>::is_always_lock_free, "ring sequence/position atomics must be always-lock-free across processes");
static_assert(std::atomic<std::uint32_t>::is_always_lock_free, "ring refcount/flag atomics must be always-lock-free across processes");
static_assert(std::is_standard_layout_v<cursor_t>, "cursor_t must be standard-layout for SHM placement");
static_assert(std::is_standard_layout_v<control_header_t>, "control_header_t must be standard-layout for SHM placement");

// An unintended field add or reorder would shift every in-region offset and mismap a peer; a deliberate layout change
// updates this size and bumps k_ring_magic, so an old region fails closed on attach.
static_assert(sizeof(control_header_t) == k_cache_line * 3 + k_max_consumers * sizeof(cursor_t) + k_cache_line * 3,
              "control_header_t layout drift -- update the size guard and bump k_ring_magic");
static_assert(sizeof(cursor_t) == k_cache_line, "cursor_t must stay one cache line");
static_assert(sizeof(control_header_t::park) == k_cache_line && alignof(control_header_t) >= k_cache_line, "the park words must fill exactly one cache line");
static_assert(offsetof(control_header_t, park) == k_cache_line * 4 + k_max_consumers * sizeof(cursor_t), "the park line must follow the notify_generation line");
static_assert(offsetof(control_header_t, identity) == offsetof(control_header_t, publisher) + sizeof(node_id), "the ring identity must follow the publisher id");
static_assert(offsetof(control_header_t, identity) + sizeof(std::uint64_t) <= offsetof(control_header_t, cursors), "the config block must end before the cursor array");
static_assert(k_max_consumers <= 32, "a 32-bit parked-slot mask must cover every cursor");
static_assert(k_cursor_idle == UINT64_MAX, "a free cursor must read as the max sentinel the slowest-cursor scan starts from");
static_assert(!cursor_holds_position(k_cursor_idle) && cursor_waiting(UINT32_MAX) < k_cursor_idle, "a free cursor must hold no position and differ from every waiting word");

}

#endif
