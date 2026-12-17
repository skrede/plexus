#ifndef HPP_GUARD_PLEXUS_FREERTOS_FREERTOS_TIMER_H
#define HPP_GUARD_PLEXUS_FREERTOS_FREERTOS_TIMER_H

#include "plexus/freertos/detail/freertos_host_shim.h"

#include "plexus/detail/compat.h"

#include <chrono>
#include <cstdint>
#include <utility>
#include <system_error>

namespace plexus::freertos {

class freertos_executor;

// Canceling or re-arming completes a pending wait with operation_canceled, the steady-timer contract the Policy's timer
// concept is written against. The expiry is a raw tick count, compared without wrap handling.
class freertos_timer
{
public:
    using clock_type = std::chrono::steady_clock;

    explicit freertos_timer(freertos_executor &ex);

    freertos_timer(freertos_executor &ex, std::error_code &)
            : freertos_timer(ex)
    {
    }

    ~freertos_timer();

    freertos_timer(const freertos_timer &)            = delete;
    freertos_timer &operator=(const freertos_timer &) = delete;
    freertos_timer(freertos_timer &&)                 = delete;
    freertos_timer &operator=(freertos_timer &&)      = delete;

    void expires_after(std::chrono::milliseconds d)
    {
        complete_pending(std::make_error_code(std::errc::operation_canceled));
        m_expiry = xTaskGetTickCount() + pdMS_TO_TICKS(static_cast<std::uint32_t>(d.count()));
        m_active = true;
    }

    void async_wait(plexus::detail::move_only_function<void(std::error_code)> handler)
    {
        m_handler_cb = std::move(handler);
    }

    void cancel()
    {
        m_active = false;
        complete_pending(std::make_error_code(std::errc::operation_canceled));
    }

    // Lets the executor skip the tick read when no timer could fire.
    bool armed() const noexcept
    {
        return m_active && m_handler_cb;
    }

    bool try_fire(TickType_t now)
    {
        if(!m_active || !m_handler_cb || now < m_expiry)
            return false;
        m_active = false;
        complete_pending(std::error_code{});
        return true;
    }

private:
    freertos_executor &m_exec;
    TickType_t m_expiry;
    plexus::detail::move_only_function<void(std::error_code)> m_handler_cb;
    bool m_active;

    void complete_pending(std::error_code ec)
    {
        if(m_handler_cb)
        {
            auto h = std::exchange(m_handler_cb, nullptr);
            h(ec);
        }
    }
};

}

// The constructor and destructor need the complete executor, whose header includes this one, so their bodies come last.
#include "plexus/freertos/impl/freertos_timer.h"

#endif
