#ifndef HPP_GUARD_TESTS_ORACLE_DESTRUCTION_PROBE_H
#define HPP_GUARD_TESTS_ORACLE_DESTRUCTION_PROBE_H

#include "plexus/node_id.h"

#include "plexus/io/observer.h"

#include <cstdint>
#include <string_view>

namespace destruction {

// Counts every callback one node runs; a callback that runs once the node is marked destroyed is late.
struct liveness
{
    bool closed{false};
    bool destroyed{false};
    std::int32_t calls{0};
    std::int32_t late{0};
    std::int32_t served{0};
    std::int32_t delivered{0};
    std::int32_t replies{0};
    std::int32_t connected{0};

    void hit() noexcept
    {
        ++calls;
        if(destroyed)
            ++late;
    }
};

// A station declares it ahead of the node it watches, so a late edge lands on a live probe and is counted.
class probe_observer final : public plexus::io::observer
{
public:
    explicit probe_observer(liveness &live)
            : m_live(live)
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        m_live.hit();
        ++m_live.connected;
    }

    void on_peer_disconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        m_live.hit();
    }

    void on_peer_reconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        m_live.hit();
    }

    void on_peer_ready(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        m_live.hit();
    }

    void on_peer_dead(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        m_live.hit();
    }

    void on_peer_rejected(const plexus::node_id &, std::string_view, plexus::io::handshake_outcome) override
    {
        m_live.hit();
    }

    void on_peer_liveliness(const plexus::io::peer_liveliness_event &) override
    {
        m_live.hit();
    }

    void on_drop(const plexus::io::detail::drop_event &) override
    {
        m_live.hit();
    }

    void on_message_delivered(std::string_view, const plexus::io::message_info &, const plexus::io::message_view &) override
    {
        m_live.hit();
    }

    void on_rpc_serve(std::string_view, const plexus::io::rpc_view &) override
    {
        m_live.hit();
    }

    void on_rpc_reply(std::string_view, const plexus::io::rpc_reply_view &) override
    {
        m_live.hit();
    }

    void on_graph_changed(std::uint64_t) override
    {
        m_live.hit();
    }

    bool observes_data_path() const override
    {
        return true;
    }

    bool observes_liveliness() const override
    {
        return true;
    }

private:
    liveness &m_live;
};

}

#endif
