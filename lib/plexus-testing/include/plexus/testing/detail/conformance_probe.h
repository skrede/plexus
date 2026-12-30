#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_PROBE_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_PROBE_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"

#include "plexus/detail/compat.h"

#include <memory>
#include <vector>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::testing::detail {

enum class event_kind : std::uint8_t
{
    accepted,
    dialed,
    dial_failed,
    error,
    closed,
    data
};

// A source names what an event came from: one of the two transports, or a kept channel numbered from first_channel.
inline constexpr std::int32_t listener_source = 0;
inline constexpr std::int32_t dialer_source   = 1;
inline constexpr std::int32_t first_channel   = 2;

struct conformance_event
{
    event_kind kind;
    std::int32_t source;
    io::endpoint endpoint;
    std::optional<io::io_error> error;
    std::string_view scope;
    io::dial_token token;
};

inline bool is_dial_result(const conformance_event &event) noexcept
{
    return event.kind == event_kind::dialed || event.kind == event_kind::dial_failed;
}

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

    void record(std::int32_t source, event_kind kind, io::endpoint endpoint = {}, std::optional<io::io_error> error = std::nullopt, io::dial_token token = {})
    {
        m_events.push_back(conformance_event{kind, source, std::move(endpoint), error, m_scope, token});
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

template<typename Keeper>
plexus::detail::move_only_function<void(std::unique_ptr<typename Keeper::channel_type>)> accepted_sink(event_log &log, Keeper &keeper, std::int32_t source)
{
    return [&log, &keeper, source](std::unique_ptr<typename Keeper::channel_type> channel)
    {
        log.record(source, event_kind::accepted);
        keeper.adopt(source, std::move(channel));
    };
}

template<typename Keeper>
plexus::detail::move_only_function<void(std::unique_ptr<typename Keeper::channel_type>, const io::endpoint &, io::dial_token)> dialed_sink(event_log &log, Keeper &keeper,
                                                                                                                                           std::int32_t source)
{
    return [&log, &keeper, source](std::unique_ptr<typename Keeper::channel_type> channel, const io::endpoint &ep, io::dial_token token)
    {
        log.record(source, event_kind::dialed, ep, std::nullopt, token);
        keeper.adopt(source, std::move(channel));
    };
}

template<typename Transport, typename Keeper>
void install_sinks(Transport &transport, event_log &log, Keeper &keeper, std::int32_t source)
{
    transport.on_accepted(accepted_sink(log, keeper, source));
    transport.on_dialed(dialed_sink(log, keeper, source));
    transport.on_dial_failed([&log, source](const io::endpoint &ep, io::io_error e, io::dial_token token) { log.record(source, event_kind::dial_failed, ep, e, token); });
    transport.on_error([&log, source](io::io_error e) { log.record(source, event_kind::error, {}, e); });
    transport.on_closed([&log, source] { log.record(source, event_kind::closed); });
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
