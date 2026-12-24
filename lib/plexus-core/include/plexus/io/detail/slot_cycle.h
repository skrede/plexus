#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_CYCLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_CYCLE_H

#include "plexus/io/detail/slot_state.h"
#include "plexus/io/detail/slot_wiring.h"
#include "plexus/io/detail/slot_relocation.h"

#include "plexus/io/session_build_context.h"

#include "plexus/detail/compat.h"

#include <memory>
#include <utility>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class slot_table;

// A denied or closing slot retires instead of building, and runs on_emptied_cb once it holds nothing and its driver has
// settled.
template<typename Policy, typename Transport, typename Clock>
class slot_cycle
{
    using channel_type = typename Policy::byte_channel_type;
    using table_type   = slot_table<Policy, Transport, Clock>;

public:
    slot_cycle(slot_state<Policy, Transport, Clock> &state, slot_wiring<Policy, Transport, Clock> &wiring, slot_relocation<Policy, Transport, Clock> &relocation, table_type &table,
               session_build_context<Policy> &build)
            : m_table(table)
            , m_build(build)
            , m_state(state)
            , m_wiring(wiring)
            , m_relocation(relocation)
            , m_on_emptied_cb()
    {
    }

    slot_cycle(const slot_cycle &)            = delete;
    slot_cycle &operator=(const slot_cycle &) = delete;

    void rebuild(std::unique_ptr<channel_type> channel, bool inbound)
    {
        // The dial stays in flight while a channel is parked, so a second completion leaves like an unclaimed one.
        if(m_state.parked)
            return m_table.retire_unclaimed(std::move(channel));
        if(m_state.driver.redial_denied())
        {
            m_state.parked = std::move(channel);
            return retire_step();
        }
        if(m_state.session && !m_state.session->pending().closing())
            m_state.session->tear_down();
        if(rebuild_blocked())
            return park(std::move(channel));
        install(std::move(channel), inbound);
    }

    // A denied driver may be started again before the slot retires its parked channel, which would then be installed in place
    // of the new dial. A closed driver never starts, so its slot retires the channel itself, which a close waits for.
    void drop_parked()
    {
        if(m_state.parked && !m_state.driver.pending().closing())
            m_table.retire_unclaimed(std::move(m_state.parked));
    }

    void withdraw()
    {
        if(m_state.session && !m_state.session->pending().closing())
            m_state.session->tear_down();
        retire_step();
    }

    void post_resume()
    {
        m_state.posts.begin();
        Policy::post(m_build.executor,
                     [this]
                     {
                         m_state.posts.end();
                         resume_parked();
                     });
    }

    void on_emptied(plexus::detail::move_only_function<void()> cb)
    {
        m_on_emptied_cb = std::move(cb);
    }

private:
    table_type &m_table;
    session_build_context<Policy> &m_build;
    slot_state<Policy, Transport, Clock> &m_state;
    slot_wiring<Policy, Transport, Clock> &m_wiring;
    slot_relocation<Policy, Transport, Clock> &m_relocation;
    plexus::detail::move_only_function<void()> m_on_emptied_cb;

    // The session goes before the channel it borrows.
    void install(std::unique_ptr<channel_type> channel, bool inbound)
    {
        m_state.session.reset();
        retire_into_cell(std::move(m_state.record.channel));
        m_state.record.channel = std::move(channel);
        m_state.driver.mark_dial_settled();
        m_wiring.emplace(inbound);
        m_state.session->pending().on_settled([this] { post_resume(); });
    }

    void resume_parked()
    {
        if(m_state.driver.redial_denied())
            return retire_step();
        if(m_state.parked)
            return rebuild(std::move(m_state.parked), false);
        m_relocation.follow_when_free();
    }

    // A slot rebuilds in place only once its old session's waits have completed and its last retired channel has been
    // erased, so whatever either of them still has queued lands on its own object, never on a successor.
    bool rebuild_blocked()
    {
        return (m_state.session && !m_state.session->pending().settled()) || !m_state.retired.empty();
    }

    void park(std::unique_ptr<channel_type> channel)
    {
        m_state.parked = std::move(channel);
        if(m_state.session && !m_state.session->pending().settled())
            m_state.session->pending().on_settled([this] { post_resume(); });
    }

    // A denied or closing slot builds nothing: its session goes first, then its channel and a parked one leave through the
    // cell one at a time, each erase posting the next step.
    void retire_step()
    {
        release_session();
        if(!m_state.retired.empty())
            return;
        if(m_state.parked)
            return retire_into_cell(std::move(m_state.parked));
        if(m_state.session)
            return;
        if(m_state.record.channel)
            return retire_into_cell(std::move(m_state.record.channel));
        if(!m_state.driver.pending().settled())
            return;
        if(auto emptied = std::exchange(m_on_emptied_cb, nullptr))
            emptied();
    }

    void retire_into_cell(std::unique_ptr<channel_type> channel)
    {
        m_state.retired.retire(std::move(channel), [this] { post_resume(); });
    }

    // A torn-down session is destroyed once its waits have completed; a live one is left to end on its own teardown.
    void release_session()
    {
        if(!m_state.session || !m_state.session->pending().closing())
            return;
        if(m_state.session->pending().settled())
            return m_state.session.reset();
        m_state.session->pending().on_settled([this] { post_resume(); });
    }
};

}

#endif
