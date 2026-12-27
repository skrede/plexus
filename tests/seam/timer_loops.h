#ifndef HPP_GUARD_TESTS_SEAM_TIMER_LOOPS_H
#define HPP_GUARD_TESTS_SEAM_TIMER_LOOPS_H

#include "support/freertos_loopback_policy.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"

#include <catch2/catch_template_test_macros.hpp>

#if defined(PLEXUS_HAVE_ASIO)
    #include "plexus/asio/asio_policy.h"

    #include <asio/io_context.hpp>
#endif

namespace plexus::testing {

using inproc_policy   = plexus::inproc::inproc_policy;
using freertos_policy = plexus::testing::freertos_loopback_policy;

// queues_due_waits says whether the loop queues every due completion before it runs the first one, beyond the reach of
// a cancel. The other loops look for the next due timer after each completion.
template<typename Policy>
struct timer_loop;

template<>
struct timer_loop<freertos_policy>
{
    static constexpr bool queues_due_waits = false;

    void run()
    {
        executor.drain();
    }

    plexus::freertos::freertos_executor executor;
};

template<>
struct timer_loop<inproc_policy>
{
    static constexpr bool queues_due_waits = false;

    timer_loop()
            : bus()
            , executor(bus)
    {
    }

    void run()
    {
        executor.drain();
    }

    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> executor;
};

#if defined(PLEXUS_HAVE_ASIO)
using asio_policy = plexus::asio::asio_policy;

template<>
struct timer_loop<asio_policy>
{
    static constexpr bool queues_due_waits = true;

    void run()
    {
        executor.restart();
        executor.poll();
    }

    ::asio::io_context executor;
};
#endif

}

// A test case is named after its policy as it is spelled here, so the including file names the policies unqualified.
#if defined(PLEXUS_HAVE_ASIO)
    #define EVERY_TIMER_TEST_CASE(title, tags) TEMPLATE_TEST_CASE(title, tags, inproc_policy, freertos_policy, asio_policy)
#else
    #define EVERY_TIMER_TEST_CASE(title, tags) TEMPLATE_TEST_CASE(title, tags, inproc_policy, freertos_policy)
#endif

#endif
