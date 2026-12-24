#ifndef HPP_GUARD_PLEXUS_TLS_DETAIL_ACCEPT_ADMISSION_H
#define HPP_GUARD_PLEXUS_TLS_DETAIL_ACCEPT_ADMISSION_H

#include "plexus/tls/tls_channel.h"

#include "plexus/asio/detail/accept_deadline.h"

#include "plexus/io/accept_config.h"
#include "plexus/io/pending_dial_registry.h"

#include <asio/io_context.hpp>

#include <list>
#include <chrono>
#include <memory>
#include <cstddef>
#include <utility>
#include <unordered_map>

namespace plexus::tls::detail {

// At the cap the oldest half-open accept is dropped to admit the newcomer, so a flood of silent clients cannot lock a
// well-behaved one out.
class accept_admission
{
public:
    // Unlike accept_config's default, no handshake deadline applies until configure() sets one.
    explicit accept_admission(::asio::io_context &io)
            : m_config(io::accept_config{.handshake_timeout = std::chrono::nanoseconds::zero()})
            , m_arrival()
            , m_accepting()
            , m_deadline(io)
            , m_position()
    {
    }

    accept_admission(const accept_admission &)            = delete;
    accept_admission &operator=(const accept_admission &) = delete;

    void configure(const io::accept_config &cfg) noexcept
    {
        m_config = cfg;
    }

    const io::accept_config &config() const noexcept
    {
        return m_config;
    }

    template<typename Expire>
    void admit(std::unique_ptr<tls_channel> ch, Expire on_expired)
    {
        while(m_config.pending_cap != 0 && m_arrival.size() >= m_config.pending_cap)
            drop(m_arrival.front());
        auto *raw = ch.get();
        m_position.emplace(raw, m_arrival.insert(m_arrival.end(), raw));
        m_accepting.insert_accepted(raw, std::move(ch));
        m_deadline.arm(raw, m_config.handshake_timeout, std::move(on_expired));
    }

    std::unique_ptr<tls_channel> resolve(tls_channel *raw)
    {
        forget(raw);
        return m_accepting.adopt_accepted(raw);
    }

    template<typename Sink>
    void deliver_or_retire(Sink &sink, std::unique_ptr<tls_channel> ch)
    {
        m_accepting.deliver_or_retire(sink, std::move(ch));
    }

    void drop(tls_channel *raw)
    {
        forget(raw);
        m_accepting.fail_accepted(raw);
    }

    void retire_all()
    {
        m_deadline.cancel_all();
        m_position.clear();
        m_arrival.clear();
        m_accepting.retire_accepted();
    }

    std::size_t half_open_size() const noexcept
    {
        return m_accepting.accepted_size();
    }

private:
    io::accept_config m_config;
    std::list<tls_channel *> m_arrival;
    io::pending_dial_registry<tls_channel> m_accepting;
    plexus::asio::detail::accept_deadline<tls_channel> m_deadline;
    std::unordered_map<tls_channel *, std::list<tls_channel *>::iterator> m_position;

    void forget(tls_channel *raw)
    {
        m_deadline.disarm(raw);
        auto it = m_position.find(raw);
        if(it == m_position.end())
            return;
        m_arrival.erase(it->second);
        m_position.erase(it);
    }
};

}

#endif
