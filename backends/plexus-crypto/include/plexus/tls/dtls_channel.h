#ifndef HPP_GUARD_PLEXUS_TLS_DTLS_CHANNEL_H
#define HPP_GUARD_PLEXUS_TLS_DTLS_CHANNEL_H

#include "plexus/tls/dtls_cookie.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/tls/detail/dtls_context.h"
#include "plexus/tls/detail/dtls_retransmit.h"
#include "plexus/tls/detail/dtls_cookie_gate.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/byte_channel.h"
#include "plexus/io/fragmentation.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/handshake_gate.h"
#include "plexus/io/detail/close_notification.h"

#include "plexus/io/security/cert_facts.h"

#include "plexus/asio/asio_timer.h"
#include "plexus/asio/udp_server.h"

#include "plexus/datagram/mtu_budget.h"

#include "plexus/datagram/detail/reassembler.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/close_cause.h"

#include <asio/io_context.hpp>

#include <asio/ip/udp.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>

// Forward-declared OpenSSL handle: the header never sees a complete SSL — only
// the channel's sources include <openssl/ssl.h>, so OpenSSL stays out of every
// consumer translation unit (the seam split tls_credential.h uses).
struct ssl_st;

namespace plexus::tls {

// complete fires ONCE on init-finished AND verify_result==X509_V_OK AND a non-null peer cert
// (else fail-closed). After completion the peer SPKI digest is node_id and the cert subject
// node_name — NO plexus wire frame crosses the datagram channel.
class dtls_channel
{
    struct init_tag
    {
    };

public:
    enum class role
    {
        client,
        server
    };

    using reassembler_type = datagram::detail::reassembler<::asio::io_context &, plexus::asio::asio_timer>;

    // The per-channel LOGICAL payload ceiling — the upper term of min(max_payload,
    // DTLS_get_data_mtu). A caller MAY raise it above the single-datagram budget so the fragment
    // path carries large messages; the default is the single-Ethernet floor.
    static constexpr std::size_t default_max_payload = datagram::mtu_budget{}.max_payload;

    // The per-channel DTLS RECORD MTU handed to SSL_set_mtu (the encrypted budget the fragmenter
    // splits against). DECOUPLED from max_payload: raising the logical ceiling lets a message
    // fragment while each fragment still rides one DTLS record bounded by this MTU.
    static constexpr std::size_t default_record_mtu = datagram::mtu_budget{}.max_payload;

    // 60 s is RFC 6347's and OpenSSL's own cap, so the default schedule is OpenSSL's.
    static constexpr std::chrono::microseconds default_retransmit_ceiling{std::chrono::seconds{60}};

    static constexpr std::chrono::microseconds min_retransmit_ceiling = detail::k_min_retransmit_ceiling;
    static constexpr bool self_securing                               = true;

    // Build over the shared udp_server: own NO socket, share the credential's SSL_CTX (up_ref'd),
    // publish the per-instance peer-addr + the transport's borrowed cookie state into the SSL
    // ex_data, and set accept/connect state per role. max_message_bytes is the per-MESSAGE ceiling
    // (send-side oversize-reject + the reassembler's ceiling); reassembly_budget the aggregate
    // memory cap; reassembly_timeout the per-message reclaim window. All required-WITH-default.
    dtls_channel(::asio::io_context &io, plexus::asio::udp_server &server, ::asio::ip::udp::endpoint dest, const tls_credential &cred, io::security::cookie_secret &cookie_state, role r,
                 std::size_t max_payload = default_max_payload, std::size_t record_mtu = default_record_mtu, std::size_t max_message_bytes = io::global_default_max_message_bytes,
                 std::size_t reassembly_budget = io::reassembly_memory_budget, std::chrono::milliseconds reassembly_timeout = reassembler_type::config{}.per_message_timeout,
                 std::chrono::microseconds retransmit_ceiling = default_retransmit_ceiling);

    // Continues, as the server, the handshake the cookie gate admitted on its SSL, whose verified ClientHello it holds.
    dtls_channel(::asio::io_context &io, plexus::asio::udp_server &server, ::asio::ip::udp::endpoint dest, const tls_credential &cred, io::security::cookie_secret &cookie_state,
                 detail::dtls_admitted admitted, std::size_t max_payload, std::size_t record_mtu, std::size_t max_message_bytes, std::size_t reassembly_budget,
                 std::chrono::milliseconds reassembly_timeout, std::chrono::microseconds retransmit_ceiling);

    dtls_channel(const dtls_channel &)            = delete;
    dtls_channel &operator=(const dtls_channel &) = delete;
    dtls_channel(dtls_channel &&)                 = delete;
    dtls_channel &operator=(dtls_channel &&)      = delete;

    ~dtls_channel();

    void send(std::span<const std::byte> bytes);
    void close();

    io::endpoint remote_endpoint() const;

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_on_data_cb = std::move(cb);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_closed.install(std::move(cb));
        notify_closed();
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    void on_protocol_close(plexus::detail::move_only_function<void(wire::close_cause)> cb)
    {
        m_on_protocol_close_cb = std::move(cb);
    }

    // The transport's private teardown seam, fired from the dtor (distinct from on_closed/on_error
    // the engine claims): it lets the transport erase its non-owning demux ref when the owner
    // destroys the channel, so a later datagram is a clean MISS not a freed-pointer deref.
    void on_teardown(plexus::detail::move_only_function<void()> cb)
    {
        m_on_teardown_cb = std::move(cb);
    }

    // A fire-through datagram channel keeps no bounded egress queue (the handshake_gate buffers
    // only during the handshake), so it reports 0 — "always accepts".
    std::size_t backpressured() const noexcept
    {
        return 0;
    }

    // The stable per-construction egress-scheduler key (unique per object so a reused heap address
    // cannot bleed a stale band entry across).
    std::uint64_t scheduler_key() const noexcept
    {
        return m_scheduler_key;
    }

    // Fires ONCE on a verified mutual completion (the transport resolves the FSM
    // via handshake_fsm::on_external_complete from this edge). Set before driving.
    void on_external_complete(plexus::detail::move_only_function<void()> cb)
    {
        m_on_external_complete_cb = std::move(cb);
    }

    // Kick the handshake: synthesize the ClientHello (client) / arm accept (server),
    // drain the BIO to the wire, and arm the retransmit timer. The transport calls
    // this after wiring the callbacks (an admitted server answers its held ClientHello).
    void start_handshake();

    // Called BY the transport demux on each datagram for this peer (NOT a self-run
    // recv loop — the channel owns no socket): feed the external BIO + drive SSL_read.
    void deliver_inbound(std::span<const std::byte> datagram);

    const ::asio::ip::udp::endpoint &dest() const noexcept
    {
        return m_dest;
    }

    bool is_open() const noexcept
    {
        return m_open;
    }

    bool complete() const noexcept
    {
        return m_complete_fired;
    }

    // The cert-derived peer identity, valid only after on_external_complete fired.
    const node_id &peer_node_id() const noexcept
    {
        return m_node_id;
    }

    const std::string &peer_node_name() const noexcept
    {
        return m_node_name;
    }

private:
    ::asio::io_context &m_io;
    plexus::asio::udp_server &m_server;
    ::asio::ip::udp::endpoint m_dest;
    io::security::cookie_secret &m_cookie_state;
    role m_role;
    std::size_t m_max_payload;
    std::size_t m_record_mtu;
    std::size_t m_max_message_bytes;
    std::size_t m_reassembly_budget;
    std::chrono::milliseconds m_reassembly_timeout;
    std::chrono::microseconds m_retransmit_ceiling;
    std::uint64_t m_scheduler_key; // stable per-construction egress key

    detail::shared_ssl_ctx m_ssl_ctx; // up_ref'd shared SSL_CTX
    ssl_st *m_ssl;
    void *m_external_bio; // BIO* (opaque in the header)
    plexus::asio::asio_timer m_retransmit;

    // A send before the ready edge is dropped, never submitted, so the gate's buffer stays empty.
    io::detail::handshake_gate m_gate;

    std::vector<unsigned char> m_peer_addr_block; // [len][addr bytes] for the cookie cb
    // Sized at construction from m_record_mtu (+ record framing/cipher headroom), NOT a fixed constant: SSL_read
    // discards an over-buffer record, and drain_outbound packs whole records into datagrams of at most this size.
    std::vector<unsigned char> m_drain_buf;

    std::vector<std::byte> m_frag_scratch;
    std::uint16_t m_out_msg_id; // per-message fragment grouping id (sender)
    std::unique_ptr<reassembler_type> m_reassembler;

    // The verify callback stashes the leaf's facts here through the SSL ex_data slot, so the cert is extracted once.
    io::security::cert_facts m_peer_facts;
    node_id m_node_id;
    std::string m_node_name;

    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data_cb;
    plexus::detail::move_only_function<void()> m_on_teardown_cb;
    plexus::detail::move_only_function<void(io::io_error)> m_on_error_cb;
    plexus::detail::move_only_function<void(wire::close_cause)> m_on_protocol_close_cb;
    plexus::detail::move_only_function<void()> m_on_external_complete_cb;

    io::detail::pending_ops m_ops;
    io::detail::close_notification m_closed;
    bool m_open;
    bool m_complete_fired;

    dtls_channel(init_tag, ::asio::io_context &io, plexus::asio::udp_server &server, ::asio::ip::udp::endpoint dest, const tls_credential &cred,
                 io::security::cookie_secret &cookie_state, role r, std::size_t max_payload, std::size_t record_mtu, std::size_t max_message_bytes, std::size_t reassembly_budget,
                 std::chrono::milliseconds reassembly_timeout, std::chrono::microseconds retransmit_ceiling);

    long dtls_mtu() const noexcept
    {
        return static_cast<long>(m_record_mtu);
    }

    void secure_send(std::span<const std::byte> bytes);
    // The post-handshake encrypted per-record budget (DTLS_get_data_mtu, capped by the logical
    // ceiling); the fragmenter splits against THIS so each fragment rides one DTLS record.
    std::size_t record_budget() const noexcept;
    // Split an oversize-but-fragmentable frame across numbered records (each one FRAGMENTED-bit
    // envelope); a frame beyond the bounded max-message size is rejected, not fragmented.
    void send_large(std::span<const std::byte> bytes);
    // A decrypted inbound FRAGMENTED record: decode its sub-header (fail-closed) and feed the
    // bounded reassembler; a completed message posts on_data.
    void feed_fragment(std::span<const std::byte> frame);
    void ensure_reassembler();
    void drain_outbound();
    std::size_t pack_record(std::size_t packed);
    std::size_t send_datagram(std::size_t length);
    void drain_inbound();
    void try_complete();
    void arm_retransmit();
    void on_retransmit();
    void fail(io::io_error e);
    void shut_down();
    void notify_closed();
    void post_on_data(std::span<const std::byte> frame);
    void create_ssl();
    void configure_ssl();
    void publish_cookie_ex_data();
    void capture_peer_identity();
};

}

static_assert(plexus::io::byte_channel<plexus::tls::dtls_channel>, "dtls_channel must satisfy byte_channel — check the send/close/on_* surface");

#endif
