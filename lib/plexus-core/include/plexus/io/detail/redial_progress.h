#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_REDIAL_PROGRESS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_REDIAL_PROGRESS_H

#include "plexus/io/dial_token.h"
#include "plexus/io/redial_state.h"

#include <cstdint>

namespace plexus::io::detail {

// A public base of the redial driver, so that whoever holds the driver reads the state. Only the driver moves it, except
// that news of a peer lifts a surrender.
class redial_progress
{
public:
    explicit redial_progress(std::uint32_t slot) noexcept
            : m_token{slot, 0}
            , m_state(redial_state::idle)
    {
    }

    redial_state state() const noexcept
    {
        return m_state;
    }

    // The newest dial's token until its attempt ends. Generation 0 names no dial, so a late result of an ended attempt never
    // matches.
    dial_token token() const noexcept
    {
        const bool attempting = dialing() || m_state == redial_state::handed_over;
        return {m_token.index, attempting ? m_token.generation : 0};
    }

    // An answered dial stays in flight until its channel is installed.
    bool dialing() const noexcept
    {
        return m_state == redial_state::dialing || m_state == redial_state::installing;
    }

    bool redial_denied() const noexcept
    {
        return m_state == redial_state::denied || m_state == redial_state::closed;
    }

    bool is_surrendered() const noexcept
    {
        return m_state == redial_state::surrendered || m_state == redial_state::refused;
    }

    void lift_surrender() noexcept
    {
        if(is_surrendered())
            m_state = redial_state::idle;
    }

protected:
    // The only way out of a denial.
    dial_token begin_dial() noexcept
    {
        if(m_state == redial_state::closed)
            return m_token;
        m_state = redial_state::dialing;
        if(++m_token.generation == 0)
            ++m_token.generation;
        return m_token;
    }

    void answer_dial() noexcept
    {
        if(m_state == redial_state::dialing)
            m_state = redial_state::installing;
    }

    void hand_over() noexcept
    {
        if(dialing())
            m_state = redial_state::handed_over;
    }

    // No result moves a denied or a closed driver. The switch has no default arm so that a new state fails the build
    // under -Wswitch until it is given a verdict here.
    void leave_for(redial_state next) noexcept
    {
        switch(m_state)
        {
            case redial_state::closed:
                return;
            case redial_state::denied:
                if(next == redial_state::closed)
                    m_state = next;
                return;
            case redial_state::idle:
            case redial_state::dialing:
            case redial_state::installing:
            case redial_state::handed_over:
            case redial_state::connected:
            case redial_state::backing_off:
            case redial_state::surrendered:
            case redial_state::refused:
                m_state = next;
                return;
        }
    }

private:
    dial_token m_token;
    redial_state m_state;
};

}

#endif
