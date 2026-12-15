#ifndef HPP_GUARD_TESTS_INTEGRATION_DISCOVERY_TEST_DISCOVERY_NOALLOC_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_DISCOVERY_TEST_DISCOVERY_NOALLOC_COMMON_H

#include "plexus/discovery/detail/announcement_card.h"

#include "plexus/discovery/discovery.h"
#include "plexus/discovery/contact_card.h"
#include "plexus/discovery/discovery_options.h"
#include "plexus/discovery/multicast_discovery.h"

#include "plexus/wire/announcement.h"

#include "plexus/node_id.h"

#include "plexus/stream/datagram_socket.h"

#include "plexus/detail/compat.h"

#include "plexus/testing/inline_verbs.h"

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <system_error>

namespace discovery_noalloc_fixture {

struct sink_timer;

struct sink_executor
{
    sink_timer *armed{nullptr};
};

// A controllable timer: async_wait records the re-announce callback into a reused move_only_fn
// slot (a single this-capture, so it lives in the SBO and never allocates), and fire() invokes it
// to drive one production re-announce. arm_timer re-installs the same small callback each tick, so
// the steady-state re-announce path stores it without heap churn. The timer registers itself on
// the executor so the test can drive the discovery's internally-owned timer.
struct sink_timer
{
    explicit sink_timer(sink_executor &ex)
            : last_delay{0}
            , arms(0)
    {
        ex.armed = this;
    }

    void expires_after(std::chrono::milliseconds delay)
    {
        last_delay = delay;
        ++arms;
    }

    void async_wait(plexus::detail::move_only_function<void(std::error_code)> cb)
    {
        m_cb = std::move(cb);
    }

    void cancel()
    {
        m_cb = nullptr;
    }

    void fire()
    {
        if(m_cb)
            m_cb(std::error_code{});
    }

    std::chrono::milliseconds last_delay; // the interval the jittered re-arm requested
    int arms;
    plexus::detail::move_only_function<void(std::error_code)> m_cb;
};

struct sink_policy : plexus::testing::inline_verbs<sink_executor &>
{
    using timer_type = sink_timer;
    using byte_owner = std::shared_ptr<const void>;
};

// A non-allocating datagram_socket: send_multicast records the emitted bytes into a reused buffer
// (no per-emit alloc once warm, mirroring the inproc sink_channel), and captured on_datagram lets
// the test replay a recorded announcement straight into the discovery decode path. endpoint_type
// is a minimal value carrying the source host string the decode path reads back.
class sink_datagram_socket
{
public:
    struct address_view
    {
        std::string host;
        std::string to_string() const
        {
            return host;
        }
    };
    struct endpoint_type
    {
        std::string host;
        void port(std::uint16_t)
        {
        }

        address_view address() const
        {
            return {host};
        }
    };

    sink_datagram_socket()
            : sends(0)
    {
    }

    std::error_code bind(const endpoint_type &)
    {
        return {};
    }

    void send_multicast(std::span<const std::byte> bytes)
    {
        last.assign(bytes.begin(), bytes.end());
        ++sends;
    }

    void on_datagram(plexus::detail::move_only_function<void(const endpoint_type &, std::span<const std::byte>)> cb)
    {
        m_on_datagram = std::move(cb);
    }

    void close()
    {
    }

    void replay(const std::string &source_host)
    {
        if(m_on_datagram)
            m_on_datagram(endpoint_type{source_host}, last);
    }

    void replay_bytes(const std::string &source_host, std::span<const std::byte> bytes)
    {
        if(m_on_datagram)
            m_on_datagram(endpoint_type{source_host}, bytes);
    }

    int sends;
    std::vector<std::byte> last;

private:
    plexus::detail::move_only_function<void(const endpoint_type &, std::span<const std::byte>)> m_on_datagram;
};

static_assert(plexus::stream::datagram_socket<sink_datagram_socket>);

struct sink_discovery
{
    explicit sink_discovery(plexus::discovery::discovery_options opts)
            : ex{}
            , sock{}
            , disco{ex, sock, std::move(opts)}
    {
    }

    sink_executor ex;
    sink_datagram_socket sock;
    plexus::discovery::multicast_discovery<sink_datagram_socket, sink_policy> disco;
};

inline plexus::discovery::service_info make_card()
{
    plexus::node_id id{};
    id[0]          = std::byte{0x11};
    id[15]         = std::byte{0xb4};
    const auto hex = plexus::discovery::detail::hex_encode(id);
    return {hex, {}, plexus::discovery::assemble_contact_card(id, {{"tcp", 5555}})};
}

// A distinct-id announcement standing in for a real peer: its node_id differs from make_card's, so
// the self-exclusion guard admits it and the inbound resolve path is exercised (the node's own echo
// is excluded, never a peer's).
inline std::vector<std::byte> make_peer_datagram()
{
    plexus::node_id id{};
    id[0]  = std::byte{0x22};
    id[15] = std::byte{0xc5};
    return plexus::wire::encode_announcement(plexus::discovery::detail::announcement_from_card(id, {{"tcp", 5555}}, 30, 0));
}

}

#endif
