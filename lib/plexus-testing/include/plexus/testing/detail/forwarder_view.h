#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_FORWARDER_VIEW_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_FORWARDER_VIEW_H

#include "plexus/detail/inspection_key.h"

#include <utility>

namespace plexus::testing::detail {

template<typename Forwarder>
class forwarder_view
{
public:
    using demand_type = decltype(std::declval<Forwarder &>().demand(std::declval<plexus::detail::inspection_key>()));
    using latch_type  = decltype(std::declval<Forwarder &>().latch(std::declval<plexus::detail::inspection_key>()));
    using egress_type = decltype(std::declval<Forwarder &>().egress(std::declval<plexus::detail::inspection_key>()));
    using fan_type    = decltype(std::declval<Forwarder &>().fan(std::declval<plexus::detail::inspection_key>()));
    using intake_type = decltype(std::declval<Forwarder &>().intake(std::declval<plexus::detail::inspection_key>()));

    forwarder_view(Forwarder &forwarder, plexus::detail::inspection_key key) noexcept
            : m_forwarder(forwarder)
            , m_key(key)
    {
    }

    demand_type demand() const noexcept
    {
        return m_forwarder.demand(m_key);
    }

    latch_type latch() const noexcept
    {
        return m_forwarder.latch(m_key);
    }

    egress_type egress() const noexcept
    {
        return m_forwarder.egress(m_key);
    }

    fan_type fan() const noexcept
    {
        return m_forwarder.fan(m_key);
    }

    intake_type intake() const noexcept
    {
        return m_forwarder.intake(m_key);
    }

private:
    Forwarder &m_forwarder;
    plexus::detail::inspection_key m_key;
};

}

#endif
