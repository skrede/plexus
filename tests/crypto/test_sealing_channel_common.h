#ifndef HPP_GUARD_TESTS_CRYPTO_TEST_SEALING_CHANNEL_COMMON_H
#define HPP_GUARD_TESTS_CRYPTO_TEST_SEALING_CHANNEL_COMMON_H

#include "test_authenticated_channel_common.h"

#include "plexus/crypto/sealing_channel.h"

#include "plexus/io/endpoint.h"

#include "plexus/io/security/session_keys.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/handshake.h"

#include "plexus/detail/compat.h"

#include <span>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace sealing_channel_fixture {

using namespace authenticated_channel_fixture;
using plexus::crypto::sealing_channel;
using plexus::io::security::session_keys;

using frames  = std::vector<std::vector<std::byte>>;
using data_cb = plexus::detail::move_only_function<void(std::span<const std::byte>)>;
using drop_cb = plexus::detail::move_only_function<void(const plexus::io::detail::drop_event &)>;

inline session_keys keys_of(const derived_keys &k, std::uint8_t cipher = plexus::wire::cipher_offer_bits::chacha20_poly1305)
{
    return session_keys{.cipher = cipher, .send = k.k_send, .recv = k.k_recv};
}

// Keeps its data handler on the heap, replaced on each registration, and calls one handler for a whole read, so a
// registration made during a delivery frees a closure the read still uses, which ASan reports.
struct scheme_inner : wire_lower
{
    explicit scheme_inner(std::string scheme)
            : m_scheme(std::move(scheme))
            , m_registrations(0)
            , m_on_data_cb()
            , m_on_drop_cb()
    {
    }

    plexus::io::endpoint remote_endpoint() const
    {
        return {m_scheme, "peer"};
    }

    void on_data(data_cb cb)
    {
        ++m_registrations;
        m_on_data_cb = std::make_unique<data_cb>(std::move(cb));
    }

    void feed(const frames &read)
    {
        data_cb &handler = *m_on_data_cb;
        for(const auto &frame : read)
            handler(frame);
    }

    std::size_t backpressured() const
    {
        return 3;
    }

    std::uint64_t scheduler_key() const
    {
        return 41;
    }

    std::size_t write_queue_capacity() const
    {
        return 4096;
    }

    std::size_t max_frame_bytes() const
    {
        return 1500;
    }

    void on_drop(drop_cb cb)
    {
        m_on_drop_cb = std::move(cb);
    }

    std::string m_scheme;
    std::int32_t m_registrations;
    std::unique_ptr<data_cb> m_on_data_cb;
    drop_cb m_on_drop_cb;
};

struct sealed_rig
{
    explicit sealed_rig(std::string scheme)
            : m_owned(std::make_unique<scheme_inner>(std::move(scheme)))
            , m_inner(*m_owned)
            , m_channel(std::move(m_owned))
            , m_delivered()
    {
        m_channel.on_data([this](std::span<const std::byte> f) { m_delivered.emplace_back(f.begin(), f.end()); });
    }

    std::unique_ptr<scheme_inner> m_owned;
    scheme_inner &m_inner;
    sealing_channel<scheme_inner> m_channel;
    frames m_delivered;
};

}

#endif
