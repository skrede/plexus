#include <asio/io_context.hpp>

#include <asio/posix/stream_descriptor.hpp>

#include <unistd.h>
#include <liburing.h>

#include <catch2/catch_test_macros.hpp>

#include <sys/mman.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>

#include <linux/futex.h>

#include <ctime>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <system_error>

// The thread-free notifier spike (NON-GATING). It answers ONE question
// with host evidence: can an IORING_OP_FUTEX_WAIT completion on a MAP_SHARED
// word be reaped THROUGH the user's asio reactor WITHOUT a plexus-spawned
// thread? The integration is genuinely unproven on this host because the
// vendored asio is on the epoll backend (no ASIO_HAS_IO_URING), so asio will not
// natively drive io_uring — the only seam is io_uring_register_eventfd ->
// asio::posix::stream_descriptor::async_wait, which this spike exercises end to
// end. The result is recorded as evidence; it does NOT gate anything
// (the bounded-thread + eventfd fallback is the proven floor).

namespace {

// Raw cross-address-space FUTEX_WAKE — no FUTEX_PRIVATE_FLAG, so the wake
// crosses the MAP_SHARED page into the waiting process (the cross-process wake;
// std::atomic::notify is process-local-table-broken here).
long futex_wake_shared(std::uint32_t *word, int count)
{
    return ::syscall(SYS_futex, word, FUTEX_WAKE, count, nullptr, nullptr, 0);
}

// The only asio seam available on the epoll-backed asio: an eventfd the io_uring kernel side signals on every CQE, which
// asio's reactor waits on. A readable eventfd means "a CQE is pending"; the reactor turn then reaps it with no plexus
// thread.
int register_cqe_eventfd(io_uring &ring)
{
    const int evfd = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    REQUIRE(evfd >= 0);
    REQUIRE(::io_uring_register_eventfd(&ring, evfd) == 0);
    return evfd;
}

// Arms a futex-wait SQE that completes when *word changes away from 0.
void submit_futex_wait(io_uring &ring, std::uint32_t *word)
{
    io_uring_sqe *sqe = ::io_uring_get_sqe(&ring);
    REQUIRE(sqe != nullptr);
    ::io_uring_prep_futex_wait(sqe, word, /*val=*/0, FUTEX_BITSET_MATCH_ANY, FUTEX2_SIZE_U32, 0);
    REQUIRE(::io_uring_submit(&ring) == 1);
}

// The child bumps the word and FUTEX_WAKEs it after a beat that lets the parent arm (a lost wake would just make the
// spike inconclusive, not wrong: the parent has a timeout).
pid_t fork_waker(std::uint32_t *word)
{
    const pid_t pid = ::fork();
    if(pid == 0)
    {
        const timespec nap{0, 50 * 1000 * 1000};
        ::nanosleep(&nap, nullptr);
        __atomic_store_n(word, 1u, __ATOMIC_RELEASE);
        futex_wake_shared(word, 1);
        ::_exit(0);
    }
    return pid;
}

// Reaps the pending CQE on the reactor turn (no thread) and reports whether it is the futex completion (res >= 0).
bool reap_futex_cqe(io_uring &ring)
{
    io_uring_cqe *cqe = nullptr;
    if(::io_uring_peek_cqe(&ring, &cqe) != 0 || cqe == nullptr)
        return false;
    const bool completed = cqe->res >= 0;
    ::io_uring_cqe_seen(&ring, cqe);
    return completed;
}

// A readable eventfd drains its counter and reaps the CQE it announced, on the reactor turn.
void watch_cqe_eventfd(asio::posix::stream_descriptor &evt, int evfd, io_uring &ring, bool &wait_fired, bool &cqe_seen_in_reactor)
{
    evt.async_wait(asio::posix::stream_descriptor::wait_read,
                   [evfd, &ring, &wait_fired, &cqe_seen_in_reactor](const std::error_code &ec)
                   {
                       wait_fired            = !ec;
                       std::uint64_t drained = 0;
                       (void)::read(evfd, &drained, sizeof(drained));
                       cqe_seen_in_reactor = reap_futex_cqe(ring);
                   });
}

}

// The load-bearing evidence: the eventfd seam fired on the asio reactor AND the futex CQE was reaped there, with no
// plexus thread. If either is false the bounded-thread fallback is the practical primary. The reactor run is bounded so
// a missed wake cannot hang the suite.
TEST_CASE("spike: io_uring futex-wait CQE reaped through the asio reactor", "[shm][spike]")
{
    // A MAP_SHARED futex word visible to a forked child across address spaces.
    auto *word = static_cast<std::uint32_t *>(::mmap(nullptr, sizeof(std::uint32_t), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0));
    REQUIRE(word != MAP_FAILED);
    *word = 0;

    io_uring ring;
    const int ring_rc = ::io_uring_queue_init(8, &ring, 0);
    REQUIRE(ring_rc == 0);
    const int evfd = register_cqe_eventfd(ring);
    submit_futex_wait(ring, word);

    bool cqe_seen_in_reactor = false;
    const pid_t pid          = fork_waker(word);
    REQUIRE(pid > 0);

    asio::io_context io;
    asio::posix::stream_descriptor evt(io, evfd);
    bool wait_fired = false;
    watch_cqe_eventfd(evt, evfd, ring, wait_fired, cqe_seen_in_reactor);
    io.run_for(std::chrono::seconds(2));

    int status = 0;
    ::waitpid(pid, &status, 0);
    evt.release();
    ::close(evfd);
    ::io_uring_queue_exit(&ring);
    ::munmap(word, sizeof(std::uint32_t));

    INFO("eventfd async_wait fired on reactor: " << wait_fired);
    INFO("futex CQE reaped in reactor turn: " << cqe_seen_in_reactor);
    REQUIRE(wait_fired);
    REQUIRE(cqe_seen_in_reactor);
}
