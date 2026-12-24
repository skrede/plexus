#ifndef HPP_GUARD_PLEXUS_ASIO_DETAIL_ACCEPT_DEADLINE_H
#define HPP_GUARD_PLEXUS_ASIO_DETAIL_ACCEPT_DEADLINE_H

#include "plexus/io/detail/pending_ops.h"

#include "plexus/detail/compat.h"

#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>

#include <chrono>
#include <memory>
#include <cstdint>
#include <utility>
#include <system_error>
#include <unordered_map>

namespace plexus::asio::detail {

// asio cannot recall an expiry already queued with success, so every wait holds the table and the destructor empties
// it: a completion that outlives its deadline finds no entry and never runs on_expire, whose captures name the owner.
template<typename Channel>
class accept_deadline
{
    struct armed_timer
    {
        explicit armed_timer(::asio::io_context &io)
                : timer(io)
                , generation(0)
        {
        }

        ::asio::steady_timer timer;
        std::uint64_t generation;
    };

    struct table
    {
        table()
                : generation(0)
                , ops()
                , timers()
        {
        }

        std::uint64_t generation;
        io::detail::pending_ops ops;
        std::unordered_map<Channel *, armed_timer> timers;
    };

public:
    explicit accept_deadline(::asio::io_context &io)
            : m_io(io)
            , m_table(std::make_shared<table>())
    {
    }

    ~accept_deadline()
    {
        m_table->ops.on_settled(nullptr);
        cancel_all();
    }

    accept_deadline(const accept_deadline &)            = delete;
    accept_deadline &operator=(const accept_deadline &) = delete;

    void arm(Channel *raw, std::chrono::nanoseconds timeout, plexus::detail::move_only_function<void()> on_expire)
    {
        if(timeout <= std::chrono::nanoseconds::zero())
            return;
        auto &armed      = m_table->timers.try_emplace(raw, m_io).first->second;
        armed.generation = ++m_table->generation;
        armed.timer.expires_after(timeout);
        m_table->ops.begin();
        armed.timer.async_wait(
                [held = m_table, raw, generation = armed.generation, on_expire = std::move(on_expire)](std::error_code ec) mutable
                {
                    held->ops.end();
                    if(!ec)
                        expire(*held, raw, generation, on_expire);
                });
    }

    void disarm(Channel *raw)
    {
        m_table->timers.erase(raw);
    }

    void cancel_all()
    {
        m_table->timers.clear();
    }

    // The owner counts one operation until every wait armed so far has completed; a destroyed deadline ends nothing.
    void hold(io::detail::pending_ops &owner)
    {
        io::detail::hold_until_settled(owner, m_table->ops);
        m_table->ops.close();
    }

private:
    ::asio::io_context &m_io;
    std::shared_ptr<table> m_table;

    // An expiry already queued when its accept resolved still completes without error, and the address may by then key a
    // later accept, so only the latest arm of an entry expires it.
    static void expire(table &t, Channel *raw, std::uint64_t generation, plexus::detail::move_only_function<void()> &on_expire)
    {
        auto it = t.timers.find(raw);
        if(it == t.timers.end() || it->second.generation != generation)
            return;
        t.timers.erase(it);
        on_expire();
    }
};

}

#endif
