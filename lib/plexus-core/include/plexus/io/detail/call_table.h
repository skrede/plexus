#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_CALL_TABLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_CALL_TABLE_H

#include "plexus/io/detail/pending_ops.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/rpc_status.h"

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <system_error>
#include <unordered_map>

namespace plexus::io::detail {

// Outstanding calls per peer, keyed by correlation id. A deadline's handler looks its entry up by (node_name, corr_id)
// in this table rather than capturing the entry, which moves.
template<typename Timer>
class call_table
{
public:
    using on_response_fn = plexus::detail::move_only_function<void(wire::rpc_status, std::span<const std::byte>)>;

    struct entry
    {
        std::string fqn;
        on_response_fn on_response;
        std::unique_ptr<Timer> timer;
    };

    using peer_calls = std::unordered_map<std::uint64_t, entry>;

    call_table()
            : m_peers()
    {
    }

    peer_calls &of(const std::string &node_name)
    {
        return m_peers[node_name];
    }

    // Each wait is one operation counted on ops, whose owner outlives the entry's timer and holds this table. An entry
    // that already resolved arms none.
    void arm(pending_ops &ops, const std::string &node_name, std::uint64_t corr_id, std::chrono::nanoseconds deadline)
    {
        entry *pending = find(node_name, corr_id);
        if(pending == nullptr)
            return;
        Timer &timer = *pending->timer;
        timer.expires_after(std::chrono::duration_cast<std::chrono::milliseconds>(deadline));
        ops.begin();
        timer.async_wait(
                [this, &ops, node_name, corr_id](std::error_code ec)
                {
                    ops.end();
                    if(!ec)
                        fire_timeout(node_name, corr_id);
                });
    }

    // Moved out before its callback fires, so a completion that issues a call never sees its own entry.
    std::optional<entry> take(const std::string &node_name, std::uint64_t corr_id)
    {
        auto peer_it = m_peers.find(node_name);
        if(peer_it == m_peers.end())
            return std::nullopt;
        auto entry_it = peer_it->second.find(corr_id);
        if(entry_it == peer_it->second.end())
            return std::nullopt;
        auto taken = std::move(entry_it->second);
        peer_it->second.erase(entry_it);
        return taken;
    }

    // Moved out before any callback fires: a completion may issue a call that inserts into the table, rehashing it or
    // mutating this peer's entries under a live iterator.
    peer_calls take_peer(const std::string &node_name)
    {
        auto peer_it = m_peers.find(node_name);
        if(peer_it == m_peers.end())
            return {};
        auto taken = std::move(peer_it->second);
        m_peers.erase(peer_it);
        return taken;
    }

    template<typename Visit>
    void for_each(Visit &&visit)
    {
        for(auto &[node_name, per_peer] : m_peers)
            for(auto &[corr_id, pending] : per_peer)
                visit(pending);
    }

    std::size_t count() const noexcept
    {
        std::size_t n = 0;
        for(const auto &[node_name, per_peer] : m_peers)
            n += per_peer.size();
        return n;
    }

    std::size_t count(const std::string &node_name) const noexcept
    {
        auto peer_it = m_peers.find(node_name);
        return peer_it == m_peers.end() ? 0 : peer_it->second.size();
    }

    static void fail(peer_calls &calls, wire::rpc_status status)
    {
        for(auto &[corr_id, pending] : calls)
        {
            pending.timer->cancel();
            pending.on_response(status, {});
        }
    }

private:
    std::unordered_map<std::string, peer_calls> m_peers;

    entry *find(const std::string &node_name, std::uint64_t corr_id)
    {
        auto peer_it = m_peers.find(node_name);
        if(peer_it == m_peers.end())
            return nullptr;
        auto entry_it = peer_it->second.find(corr_id);
        return entry_it == peer_it->second.end() ? nullptr : &entry_it->second;
    }

    // A no-op if the entry already resolved, so the expiry is idempotent against a cancel race.
    void fire_timeout(const std::string &node_name, std::uint64_t corr_id)
    {
        if(auto pending = take(node_name, corr_id))
            pending->on_response(wire::rpc_status::timeout, {});
    }
};

}

#endif
