#ifndef HPP_GUARD_PLEXUS_FREERTOS_IMPL_FREERTOS_EXECUTOR_H
#define HPP_GUARD_PLEXUS_FREERTOS_IMPL_FREERTOS_EXECUTOR_H

#include "plexus/freertos/freertos_timer.h"

#include <algorithm>

namespace plexus::freertos {

// The tick is read only when some timer could fire, the asio reactor discipline.
inline bool freertos_executor::fire_due_timer()
{
    const bool any_armed = std::any_of(m_timers.begin(), m_timers.end(), [](const freertos_timer *t) { return t->armed(); });
    if(!any_armed)
        return false;
    const TickType_t now = now_ticks();
    for(auto *t : m_timers)
        if(t->try_fire(now))
            return true;
    return false;
}

}

#endif
