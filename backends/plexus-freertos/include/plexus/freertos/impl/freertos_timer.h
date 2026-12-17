#ifndef HPP_GUARD_PLEXUS_FREERTOS_IMPL_FREERTOS_TIMER_H
#define HPP_GUARD_PLEXUS_FREERTOS_IMPL_FREERTOS_TIMER_H

#include "plexus/freertos/freertos_executor.h"

namespace plexus::freertos {

inline freertos_timer::freertos_timer(freertos_executor &ex)
        : m_exec(ex)
        , m_expiry()
        , m_handler_cb()
        , m_active(false)
{
    m_exec.register_timer(this);
}

inline freertos_timer::~freertos_timer()
{
    m_exec.deregister_timer(this);
}

}

#endif
