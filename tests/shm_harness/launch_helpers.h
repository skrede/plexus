#ifndef HPP_GUARD_TESTS_SHM_HARNESS_LAUNCH_HELPERS_H
#define HPP_GUARD_TESTS_SHM_HARNESS_LAUNCH_HELPERS_H

#include <chrono>
#include <thread>

namespace shm_harness {

using namespace std::chrono_literals;

template<typename Pred>
bool wait_until(Pred pred, std::chrono::milliseconds bound)
{
    const auto deadline = std::chrono::steady_clock::now() + bound;
    while(!pred() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(1ms);
    return pred();
}

}

#endif
