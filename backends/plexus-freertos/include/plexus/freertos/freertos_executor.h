#ifndef HPP_GUARD_PLEXUS_FREERTOS_FREERTOS_EXECUTOR_H
#define HPP_GUARD_PLEXUS_FREERTOS_FREERTOS_EXECUTOR_H

#include "plexus/freertos/posted_work.h"

#include "plexus/freertos/detail/freertos_ingress.h"
#include "plexus/freertos/detail/freertos_host_shim.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/fail_closed.h"
#include "plexus/detail/driver_record.h"

#include <deque>
#include <chrono>
#include <vector>
#include <cstdint>
#include <utility>
#include <algorithm>

namespace plexus::freertos {

class freertos_timer;

// pump() runs one unit of work in a fixed priority (a posted callback, one queued item, then a due timer) and returns
// false only at quiescence. It never blocks: a spin here would starve the idle task and trip the task watchdog, so the
// blocking idle is park(), called by the super-loop driver.
class freertos_executor
{
    using pump_scope = plexus::detail::driver_record<TaskHandle_t>::step_scope;

public:
    static constexpr std::uint32_t k_queue_depth = 16;

    freertos_executor()
            : m_queue(xQueueCreate(k_queue_depth, sizeof(posted_work)))
            , m_live_tasks(0)
            , m_timers()
            , m_ingress()
            , m_driver()
            , m_posted()
    {
    }

    freertos_executor(const freertos_executor &)            = delete;
    freertos_executor &operator=(const freertos_executor &) = delete;
    freertos_executor(freertos_executor &&)                 = delete;
    freertos_executor &operator=(freertos_executor &&)      = delete;

    // A task it still counts could post into the freed queue, so destruction under one aborts.
    ~freertos_executor()
    {
        if(m_live_tasks != 0)
            plexus::detail::on_fatal("freertos_executor: destroyed while a task it counts can still post to it");
        vQueueDelete(m_queue);
    }

    void post(plexus::detail::move_only_function<void()> fn)
    {
        m_posted.push_back(std::move(fn));
    }

    // The one ingress safe from another task: the FreeRTOS queue, never the unsynchronized m_posted deque. False means
    // the work was not enqueued and the producer keeps its slot; a zero wait never parks.
    bool post_from_task(posted_work w, TickType_t wait) noexcept
    {
        return xQueueSend(m_queue, &w, wait) == pdTRUE;
    }

    bool post_from_thread(plexus::detail::move_only_function<void()> fn)
    {
        return m_ingress.post(std::move(fn), [this](posted_work w) { return post_from_task(w, 0); });
    }

    std::uint32_t ingress_dropped() const noexcept
    {
        return m_ingress.dropped();
    }

    void note_task_started() noexcept
    {
        ++m_live_tasks;
    }

    void note_task_exited() noexcept
    {
        --m_live_tasks;
    }

    bool running_in_this_thread() noexcept
    {
        return m_driver.running_in(xTaskGetCurrentTaskHandle());
    }

    bool inside_executor() const noexcept
    {
        return m_driver.inside(xTaskGetCurrentTaskHandle());
    }

    void release_driver() noexcept
    {
        m_driver.release();
    }

    // Blocks on the queue rather than delaying, so a post from another task runs at once instead of after the interval.
    // The queue is depth-bounded, so a post burst drains and re-parks rather than spinning the idle task out.
    void park(std::chrono::milliseconds interval) noexcept
    {
        posted_work w{};
        if(xQueueReceive(m_queue, &w, pdMS_TO_TICKS(static_cast<std::uint32_t>(interval.count()))) == pdTRUE)
        {
            const TaskHandle_t self = xTaskGetCurrentTaskHandle();
            const pump_scope scope(m_driver, self);
            m_driver.claim_step(self, "pump");
            w.invoke(w.ctx);
        }
    }

    bool pump()
    {
        const TaskHandle_t self = xTaskGetCurrentTaskHandle();
        const pump_scope scope(m_driver, self);
        m_driver.claim_step(self, "pump");
        if(!m_posted.empty())
        {
            auto fn = std::move(m_posted.front());
            m_posted.pop_front();
            fn();
            return true;
        }

        posted_work w{};
        if(xQueueReceive(m_queue, &w, 0) == pdTRUE)
        {
            w.invoke(w.ctx);
            return true;
        }

        return fire_due_timer();
    }

    void drain()
    {
        while(pump())
        {
        }
    }

    void register_timer(freertos_timer *t)
    {
        if(std::find(m_timers.begin(), m_timers.end(), t) == m_timers.end())
            m_timers.push_back(t);
    }

    void deregister_timer(freertos_timer *t) noexcept
    {
        std::erase(m_timers, t);
    }

private:
    QueueHandle_t m_queue;
    std::uint32_t m_live_tasks;
    std::vector<freertos_timer *> m_timers;
    detail::freertos_ingress<k_queue_depth> m_ingress;
    plexus::detail::driver_record<TaskHandle_t> m_driver;
    std::deque<plexus::detail::move_only_function<void()>> m_posted;

    static TickType_t now_ticks() noexcept
    {
        return xTaskGetTickCount();
    }

    bool fire_due_timer();
};

}

// fire_due_timer() needs the complete timer, whose header includes this one, so its body comes last.
#include "plexus/freertos/impl/freertos_executor.h"

#endif
