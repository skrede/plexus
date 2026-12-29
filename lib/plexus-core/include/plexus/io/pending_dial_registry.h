#ifndef HPP_GUARD_PLEXUS_IO_PENDING_DIAL_REGISTRY_H
#define HPP_GUARD_PLEXUS_IO_PENDING_DIAL_REGISTRY_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/byte_channel.h"

#include "plexus/io/detail/retiring_table.h"

#include <memory>
#include <ranges>
#include <cstddef>
#include <utility>
#include <type_traits>
#include <unordered_map>

namespace plexus::io {

// The dial and accepted tables a transport holds its channels in until the engine adopts them. A fail edge may fire
// inside the channel's own member call, so no verb here destroys a channel; each hands it to the retiring table. At
// close, retire_all reports each still-pending dial as operation_aborted inside that dial's own close notification,
// after erasing it, so the dial's late completions have all run first and a transport must keep them silent. cancel
// settles the pending dials to its endpoint that carry its token the same way, since two slots can dial one endpoint at
// once.
template<typename Channel>
    requires io::byte_channel<Channel>
class pending_dial_registry
{
    struct dial
    {
        io::endpoint target;
        io::dial_token token;
        std::unique_ptr<Channel> channel;
    };

public:
    pending_dial_registry()
            : m_pending()
            , m_accepted()
            , m_retiring()
    {
    }

    pending_dial_registry(const pending_dial_registry &)            = delete;
    pending_dial_registry &operator=(const pending_dial_registry &) = delete;

    void insert(Channel *raw, std::unique_ptr<Channel> channel, io::endpoint target, io::dial_token token = {})
    {
        m_pending.insert_or_assign(raw, dial{std::move(target), token, std::move(channel)});
    }

    std::unique_ptr<Channel> resolve(Channel *raw)
    {
        auto node = m_pending.extract(raw);
        return node ? std::move(node.mapped().channel) : nullptr;
    }

    bool is_pending(Channel *raw) const
    {
        return m_pending.contains(raw);
    }

    // The empty token for a channel that is not pending, so a transport reads it before it resolves or fails the dial.
    io::dial_token token_of(Channel *raw) const
    {
        const auto entry = m_pending.find(raw);
        return entry == m_pending.end() ? io::dial_token{} : entry->second.token;
    }

    void fail(Channel *raw)
    {
        m_retiring.retire(resolve(raw));
    }

    void insert_accepted(Channel *raw, std::unique_ptr<Channel> channel)
    {
        m_accepted.insert_or_assign(raw, std::move(channel));
    }

    std::unique_ptr<Channel> adopt_accepted(Channel *raw)
    {
        auto node = m_accepted.extract(raw);
        return node ? std::move(node.mapped()) : nullptr;
    }

    void fail_accepted(Channel *raw)
    {
        m_retiring.retire(adopt_accepted(raw));
    }

    template<typename Sink, typename... Args>
    void deliver_or_retire(Sink &sink, std::unique_ptr<Channel> channel, const Args &...args)
    {
        m_retiring.deliver_or_retire(sink, std::move(channel), args...);
    }

    template<typename Sink>
    void retire_all(Sink &on_dial_failed)
    {
        auto pending = std::exchange(m_pending, {});
        for(auto &entry : std::views::values(pending))
            retire_reporting(std::move(entry), on_dial_failed);
        retire_accepted();
    }

    // Ends the dials issued without a token.
    template<typename Sink, typename Visit>
    void cancel(const io::endpoint &target, Sink &on_dial_failed, Visit on_canceled)
    {
        cancel(target, {}, on_dial_failed, std::move(on_canceled));
    }

    // on_canceled sees each canceled dial's channel before it is retired, while its address cannot yet be reused.
    template<typename Sink, typename Visit>
    void cancel(const io::endpoint &target, io::dial_token token, Sink &on_dial_failed, Visit on_canceled)
    {
        for(auto it = m_pending.begin(); it != m_pending.end();)
        {
            auto entry = it++;
            if(entry->second.target != target || entry->second.token != token)
                continue;
            auto node = m_pending.extract(entry);
            on_canceled(node.key());
            retire_reporting(std::move(node.mapped()), on_dial_failed);
        }
    }

    void retire_accepted()
    {
        auto accepted = std::exchange(m_accepted, {});
        for(auto &channel : std::views::values(accepted))
            m_retiring.retire(std::move(channel));
    }

    std::size_t pending_size() const noexcept
    {
        return m_pending.size();
    }

    std::size_t accepted_size() const noexcept
    {
        return m_accepted.size();
    }

    std::size_t retiring_size() const noexcept
    {
        return m_retiring.size();
    }

private:
    std::unordered_map<Channel *, dial> m_pending;
    std::unordered_map<Channel *, std::unique_ptr<Channel>> m_accepted;
    detail::retiring_table<Channel> m_retiring;

    template<typename Sink>
    void retire_reporting(dial &&entry, Sink &on_dial_failed)
    {
        auto channel = std::move(entry.channel);
        m_retiring.retire(std::move(channel),
                          [&on_dial_failed, ended = std::move(entry)]
                          {
                              if(!on_dial_failed)
                                  return;
                              if constexpr(std::is_invocable_v<Sink &, const io::endpoint &, io::io_error, io::dial_token>)
                                  on_dial_failed(ended.target, io::io_error::operation_aborted, ended.token);
                              else
                                  on_dial_failed(ended.target, io::io_error::operation_aborted);
                          });
    }
};

}

#endif
