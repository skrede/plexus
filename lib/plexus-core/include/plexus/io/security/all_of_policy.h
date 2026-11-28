#ifndef HPP_GUARD_PLEXUS_IO_SECURITY_ALL_OF_POLICY_H
#define HPP_GUARD_PLEXUS_IO_SECURITY_ALL_OF_POLICY_H

#include "plexus/io/security/attach_facts.h"
#include "plexus/io/security/attach_policy.h"

namespace plexus::io::security {

class all_of_policy final : public attach_policy
{
public:
    all_of_policy(const attach_policy &first, const attach_policy &second) noexcept
            : m_first(first)
            , m_second(second)
    {
    }

    bool decide(const attach_facts &facts) const noexcept override
    {
        return m_first.decide(facts) && m_second.decide(facts);
    }

private:
    const attach_policy &m_first;
    const attach_policy &m_second;
};

}

#endif
