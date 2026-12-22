#ifndef HPP_GUARD_PLEXUS_TESTING_TIMING_BOUNDS_H
#define HPP_GUARD_PLEXUS_TESTING_TIMING_BOUNDS_H

#include <chrono>

namespace plexus::testing {

#if defined(_WIN32)
// Windows completes loopback connection changes late (a refused connect takes about 2 s), and the bound spans a connect.
inline constexpr std::chrono::milliseconds accept_deadline_slack{2500};
#elif defined(__APPLE__)
// macOS coalesces timers, so a deadline can fire well after it expires.
inline constexpr std::chrono::milliseconds accept_deadline_slack{1500};
#else
inline constexpr std::chrono::milliseconds accept_deadline_slack{1000};
#endif

// With a sub-second deadline the bound stays under Windows' late loopback refusal (about 2 s), so a refusal cannot pass
// for the deadline.
inline constexpr std::chrono::milliseconds node_dial_deadline_slack{1200};

}

#endif
