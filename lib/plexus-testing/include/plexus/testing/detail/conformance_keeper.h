#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_KEEPER_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_KEEPER_H

#include "plexus/testing/detail/conformance_probe.h"

#include "plexus/io/io_error.h"

#include <map>
#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>

namespace plexus::testing::detail {

// Holds every channel a transport handed over until that channel's own on_closed, which destroys it, so no channel
// dies under a pending operation. Each kept channel records its events under its own source.
template<typename Channel>
class channel_keeper
{
    struct kept
    {
        std::int32_t origin;
        std::unique_ptr<Channel> channel;
    };

public:
    using channel_type = Channel;

    explicit channel_keeper(event_log &log)
            : m_log(log)
            , m_next(first_channel)
            , m_kept()
    {
    }

    channel_keeper(const channel_keeper &)            = delete;
    channel_keeper &operator=(const channel_keeper &) = delete;

    void adopt(std::int32_t origin, std::unique_ptr<Channel> channel)
    {
        const std::int32_t source = m_next++;
        Channel &adopted          = *channel;
        m_kept.emplace(source, kept{origin, std::move(channel)});
        adopted.on_data([&log = m_log, source](std::span<const std::byte>) { log.record(source, event_kind::data); });
        adopted.on_error([&log = m_log, source](io::io_error e) { log.record(source, event_kind::error, {}, e); });
        adopted.on_closed([this, source] { forget(source); });
    }

    std::optional<std::int32_t> kept_from(std::int32_t origin) const
    {
        for(const auto &[source, entry] : m_kept)
            if(entry.origin == origin)
                return source;
        return std::nullopt;
    }

    void close(std::int32_t source)
    {
        const verb_scope scope(m_log, "close");
        m_kept.at(source).channel->close();
    }

    void send(std::int32_t source, std::span<const std::byte> bytes)
    {
        const verb_scope scope(m_log, "send");
        m_kept.at(source).channel->send(bytes);
    }

    void close_all()
    {
        std::vector<std::int32_t> sources;
        for(const auto &item : m_kept)
            sources.push_back(item.first);
        for(const std::int32_t source : sources)
            if(m_kept.contains(source))
                close(source);
    }

    bool empty() const noexcept
    {
        return m_kept.empty();
    }

private:
    event_log &m_log;
    std::int32_t m_next;
    std::map<std::int32_t, kept> m_kept;

    void forget(std::int32_t source)
    {
        m_log.record(source, event_kind::closed);
        m_kept.erase(source);
    }
};

}

#endif
