#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_RECLAIM_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_RECLAIM_H

#include "plexus/io/detail/slot_cycle.h"
#include "plexus/io/detail/slot_state.h"
#include "plexus/io/detail/pending_ops.h"

#include "plexus/io/session_build_context.h"

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class session_slot;

template<typename Policy, typename Transport, typename Clock>
class slot_table;

// A queued resume holds the slot by reference, so the erase is posted only once the slot's queued resumes have
// settled, and re-posts behind any resume queued after that. The table counts each erase from the emptied hook to its
// run, so a close holds its owner until every erase has run.
template<typename Policy, typename Transport, typename Clock>
class slot_reclaim
{
    using slot_type  = session_slot<Policy, Transport, Clock>;
    using table_type = slot_table<Policy, Transport, Clock>;

public:
    slot_reclaim(slot_type &slot, table_type &table, session_build_context<Policy> &build, slot_state<Policy, Transport, Clock> &state, slot_cycle<Policy, Transport, Clock> &cycle)
            : m_slot(slot)
            , m_table(table)
            , m_build(build)
            , m_state(state)
            , m_cycle(cycle)
    {
    }

    slot_reclaim(const slot_reclaim &)            = delete;
    slot_reclaim &operator=(const slot_reclaim &) = delete;

    bool holds_nothing() const
    {
        return m_state.retired.empty() && !m_state.parked && !m_state.session && !m_state.record.channel && m_state.driver.pending().settled();
    }

    void reclaim()
    {
        m_state.driver.close();
        m_state.driver.pending().on_settled([this] { m_cycle.post_resume(); });
        m_cycle.on_emptied([this] { emptied(); });
    }

    void drain_into(pending_ops &owner)
    {
        if(m_state.posts.closing() && holds_nothing())
            return;
        owner.begin();
        m_cycle.on_emptied([&owner] { owner.end(); });
        m_state.driver.pending().on_settled([this] { m_cycle.post_resume(); });
        m_cycle.withdraw();
    }

private:
    slot_type &m_slot;
    table_type &m_table;
    session_build_context<Policy> &m_build;
    slot_state<Policy, Transport, Clock> &m_state;
    slot_cycle<Policy, Transport, Clock> &m_cycle;

    void emptied()
    {
        m_table.count_reclaim();
        m_state.posts.close();
        m_state.posts.on_settled([this] { post_erase(); });
    }

    void post_erase()
    {
        Policy::post(m_build.executor, [this] { erase(); });
    }

    void erase()
    {
        if(m_state.posts.count() != 0)
            return post_erase();
        m_table.erase_reclaimed(m_slot);
    }
};

}

#endif
