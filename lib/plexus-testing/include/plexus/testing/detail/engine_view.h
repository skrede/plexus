#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_ENGINE_VIEW_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_ENGINE_VIEW_H

#include "plexus/detail/inspection_key.h"

#include <utility>

namespace plexus::testing::detail {

template<typename Engine>
class engine_view
{
public:
    using relay_type = decltype(std::declval<Engine &>().relay(std::declval<plexus::detail::inspection_key>()));

    engine_view(Engine &engine, plexus::detail::inspection_key key) noexcept
            : m_engine(engine)
            , m_key(key)
    {
    }

    relay_type relay() const noexcept
    {
        return m_engine.relay(m_key);
    }

private:
    Engine &m_engine;
    plexus::detail::inspection_key m_key;
};

}

#endif
