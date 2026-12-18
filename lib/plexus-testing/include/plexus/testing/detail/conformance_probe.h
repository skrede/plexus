#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_PROBE_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_PROBE_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/detail/compat.h"

#include <memory>
#include <vector>
#include <cstdint>
#include <utility>
#include <optional>
#include <algorithm>
#include <string_view>

namespace plexus::testing::detail {

enum class event_kind : std::uint8_t
{
    accepted,
    dialed,
    dial_failed,
    error,
    closed
};

struct conformance_event
{
    event_kind kind;
    io::endpoint endpoint;
    std::optional<io::io_error> error;
    std::string_view scope;
};

class event_log
{
public:
    event_log()
            : m_scope()
            , m_events()
    {
    }

    event_log(const event_log &)            = delete;
    event_log &operator=(const event_log &) = delete;

    std::string_view enter(std::string_view verb) noexcept
    {
        return std::exchange(m_scope, verb);
    }

    void leave(std::string_view outer) noexcept
    {
        m_scope = outer;
    }

    void record(event_kind kind, io::endpoint endpoint, std::optional<io::io_error> error)
    {
        m_events.push_back(conformance_event{kind, std::move(endpoint), error, m_scope});
    }

    std::int32_t count(event_kind kind) const
    {
        return static_cast<std::int32_t>(std::ranges::count(m_events, kind, &conformance_event::kind));
    }

    const std::vector<conformance_event> &events() const noexcept
    {
        return m_events;
    }

private:
    std::string_view m_scope;
    std::vector<conformance_event> m_events;
};

class verb_scope
{
public:
    verb_scope(event_log &log, std::string_view verb)
            : m_log(log)
            , m_outer(log.enter(verb))
    {
    }

    verb_scope(const verb_scope &)            = delete;
    verb_scope &operator=(const verb_scope &) = delete;

    ~verb_scope()
    {
        m_log.leave(m_outer);
    }

private:
    event_log &m_log;
    std::string_view m_outer;
};

template<typename Channel>
plexus::detail::move_only_function<void(std::unique_ptr<Channel>)> accepted_sink(event_log &log, std::vector<std::unique_ptr<Channel>> &held)
{
    return [&log, &held](std::unique_ptr<Channel> channel)
    {
        log.record(event_kind::accepted, {}, std::nullopt);
        held.push_back(std::move(channel));
    };
}

template<typename Channel>
plexus::detail::move_only_function<void(std::unique_ptr<Channel>, const io::endpoint &)> dialed_sink(event_log &log, std::vector<std::unique_ptr<Channel>> &held)
{
    return [&log, &held](std::unique_ptr<Channel> channel, const io::endpoint &ep)
    {
        log.record(event_kind::dialed, ep, std::nullopt);
        held.push_back(std::move(channel));
    };
}

inline plexus::detail::move_only_function<void(const io::endpoint &, io::io_error)> dial_failed_sink(event_log &log)
{
    return [&log](const io::endpoint &ep, io::io_error e) { log.record(event_kind::dial_failed, ep, e); };
}

inline plexus::detail::move_only_function<void(io::io_error)> error_sink(event_log &log)
{
    return [&log](io::io_error e) { log.record(event_kind::error, {}, e); };
}

template<typename Transport, typename Channel>
void install_sinks(Transport &transport, event_log &log, std::vector<std::unique_ptr<Channel>> &held)
{
    transport.on_accepted(accepted_sink(log, held));
    transport.on_dialed(dialed_sink(log, held));
    transport.on_dial_failed(dial_failed_sink(log));
    transport.on_error(error_sink(log));
}

template<typename A, typename Pred>
bool pump_until(A &adapter, Pred done)
{
    for(std::int32_t turn = 0; turn < A::pump_budget && !done(); ++turn)
        adapter.pump();
    return done();
}

template<typename A>
void drain(A &adapter)
{
    for(std::int32_t turn = 0; turn < A::pump_budget && adapter.pump(); ++turn)
    {
    }
}

}

#endif
