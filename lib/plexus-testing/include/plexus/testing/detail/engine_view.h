#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_ENGINE_VIEW_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_ENGINE_VIEW_H

#include "plexus/detail/inspection_key.h"

#include <utility>

namespace plexus::testing::detail {

template<typename Engine>
class engine_view
{
public:
    using graph_hub_type = decltype(std::declval<Engine &>().graph_hub(std::declval<plexus::detail::inspection_key>()));
    using observers_type = decltype(std::declval<Engine &>().observers(std::declval<plexus::detail::inspection_key>()));
    using announcer_type = decltype(std::declval<Engine &>().announcer(std::declval<plexus::detail::inspection_key>()));
    using routes_type    = decltype(std::declval<Engine &>().routes(std::declval<plexus::detail::inspection_key>()));
    using sequencer_type = decltype(std::declval<Engine &>().sequencer(std::declval<plexus::detail::inspection_key>()));
    using relay_type     = decltype(std::declval<Engine &>().relay(std::declval<plexus::detail::inspection_key>()));

    engine_view(Engine &engine, plexus::detail::inspection_key key) noexcept
            : m_engine(engine)
            , m_key(key)
    {
    }

    graph_hub_type graph_hub() const noexcept
    {
        return m_engine.graph_hub(m_key);
    }

    observers_type observers() const noexcept
    {
        return m_engine.observers(m_key);
    }

    announcer_type announcer() const noexcept
    {
        return m_engine.announcer(m_key);
    }

    routes_type routes() const noexcept
    {
        return m_engine.routes(m_key);
    }

    sequencer_type sequencer() const noexcept
    {
        return m_engine.sequencer(m_key);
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
