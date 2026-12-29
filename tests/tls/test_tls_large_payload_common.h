#ifndef HPP_GUARD_TESTS_TLS_TEST_TLS_LARGE_PAYLOAD_COMMON_H
#define HPP_GUARD_TESTS_TLS_TEST_TLS_LARGE_PAYLOAD_COMMON_H

// The lifted single-message size envelope on the secure TLS stream. A large frame
// round-trips byte-equal over a live mutual-TLS loopback pair: the node per-MESSAGE
// receive ceiling + the aggregate reassembly budget + the send-side outbox byte cap are
// all raised through the tls_transport ctor (the node-options surface) so the encrypted
// message is admitted at the receiver and held in the send queue under congestion=block.

#include "plexus/tls/tls_channel.h"
#include "plexus/tls/tls_transport.h"
#include "plexus/tls/tls_credential.h"
#include "plexus/tls/spki_fingerprint.h"

#include "plexus/io/security/verify_policy.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/congestion.h"
#include "plexus/io/fragmentation.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/stream/stream_inbound.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>

#include <span>
#include <array>
#include <chrono>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <utility>
#include <optional>
#include <algorithm>
#include <filesystem>

namespace tls_large_payload_fixture {

namespace ptls   = plexus::tls;
namespace pio    = plexus::io;
namespace wire   = plexus::wire;
namespace stream = plexus::stream;

using spki_digest = std::array<std::byte, 32>;

// An EC P-256 self-signed cert+key in a fresh temp dir, with the SPKI digest recorded for
// cross-pinning (the same fixture shape the seam/trust suites use, inlined here).
struct identity_fixture
{
    std::filesystem::path dir;
    std::filesystem::path cert_path;
    std::filesystem::path key_path;
    spki_digest digest;

    explicit identity_fixture(const std::string &tag)
            : digest()
    {
        dir = std::filesystem::temp_directory_path() / ("plexus_tlslarge_" + tag + "_" + std::to_string(reinterpret_cast<std::uintptr_t>(this)));
        std::filesystem::create_directories(dir);
        cert_path = dir / "cert.pem";
        key_path  = dir / "key.pem";
        generate();
    }

    identity_fixture(const identity_fixture &)            = delete;
    identity_fixture &operator=(const identity_fixture &) = delete;

    ~identity_fixture()
    {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }

    void generate()
    {
        std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> pkey(EVP_EC_gen("P-256"), &EVP_PKEY_free);
        REQUIRE(pkey);
        std::unique_ptr<X509, decltype(&X509_free)> cert(X509_new(), &X509_free);
        REQUIRE(cert);
        ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);
        X509_gmtime_adj(X509_getm_notBefore(cert.get()), 0);
        X509_gmtime_adj(X509_getm_notAfter(cert.get()), 3600);
        X509_set_pubkey(cert.get(), pkey.get());
        X509_NAME *name = X509_get_subject_name(cert.get());
        X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char *>("plexus-tls-large"), -1, -1, 0);
        X509_set_issuer_name(cert.get(), name);
        REQUIRE(X509_sign(cert.get(), pkey.get(), EVP_sha256()) != 0);

        FILE *cf = std::fopen(cert_path.c_str(), "wb");
        REQUIRE(cf != nullptr);
        REQUIRE(PEM_write_X509(cf, cert.get()) == 1);
        std::fclose(cf);
        FILE *kf = std::fopen(key_path.c_str(), "wb");
        REQUIRE(kf != nullptr);
        REQUIRE(PEM_write_PrivateKey(kf, pkey.get(), nullptr, nullptr, 0, nullptr, nullptr) == 1);
        std::fclose(kf);
        std::filesystem::permissions(key_path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write, std::filesystem::perm_options::replace);

        auto d = ptls::spki_fingerprint(*cert.get());
        REQUIRE(d.has_value());
        digest = *d;
    }
};

inline ptls::tls_credential make_cred(const identity_fixture &self, const spki_digest &peer_pin)
{
    auto policy = std::make_shared<const pio::security::spki_pin_policy>(std::vector<spki_digest>{peer_pin});
    return ptls::load_credential(self.cert_path.string(), self.key_path.string(), policy);
}

inline std::vector<std::byte> ramp_payload(std::size_t n)
{
    std::vector<std::byte> out(n);
    for(std::size_t i = 0; i < n; ++i)
        out[i] = static_cast<std::byte>((i * 31u + (i >> 8)) & 0xFFu);
    return out;
}

inline std::vector<std::byte> unidirectional_frame(const std::vector<std::byte> &body)
{
    wire::frame_header hdr{};
    hdr.type        = wire::msg_type::unidirectional;
    hdr.payload_len = body.size();
    return wire::encode_frame(hdr, std::span<const std::byte>{body});
}

struct envelope_limits
{
    std::size_t ceiling;
    std::size_t budget;
    std::size_t outbox;
};

// Both ends raise the receive ceiling, aggregate budget and send outbox through the tls_transport constructor (the
// node-options surface); the intermediate constructor parameters keep their defaults.
struct tls_loopback_pair
{
    ::asio::io_context io;
    ptls::tls_credential server_cred;
    ptls::tls_credential client_cred;
    ptls::tls_transport server;
    ptls::tls_transport client;
    std::unique_ptr<ptls::tls_channel> accepted;
    std::unique_ptr<ptls::tls_channel> dialed;
    std::vector<std::byte> got;
    std::optional<wire::close_cause> closed;
    bool dial_failed;

    tls_loopback_pair(const identity_fixture &server_id, const identity_fixture &client_id, const envelope_limits &limits)
            : server_cred(make_cred(server_id, client_id.digest))
            , client_cred(make_cred(client_id, server_id.digest))
            , server{io, server_cred, stream::stream_inbound_options{}, true, pio::congestion::block, pio::egress_capacity::of_bytes(limits.outbox), {}, limits.ceiling, limits.budget}
            , client{io, client_cred, stream::stream_inbound_options{}, true, pio::congestion::block, pio::egress_capacity::of_bytes(limits.outbox), {}, limits.ceiling, limits.budget}
            , dial_failed(false)
    {
        server.on_accepted(
                [this](std::unique_ptr<ptls::tls_channel> ch)
                {
                    accepted = std::move(ch);
                    accepted->on_data([this](std::span<const std::byte> d) { got.assign(d.begin(), d.end()); });
                    accepted->on_protocol_close([this](wire::close_cause c) { closed = c; });
                });
        client.on_dialed([this](std::unique_ptr<ptls::tls_channel> ch, const pio::endpoint &, pio::dial_token) { dialed = std::move(ch); });
        client.on_dial_failed([this](const pio::endpoint &, pio::io_error, pio::dial_token) { dial_failed = true; });

        server.listen({"tls", "127.0.0.1:0"});
        client.dial({"tls", "127.0.0.1:" + std::to_string(server.port())});
    }

    tls_loopback_pair(const tls_loopback_pair &)            = delete;
    tls_loopback_pair &operator=(const tls_loopback_pair &) = delete;

    void await_handshake(std::chrono::seconds window)
    {
        auto handshake_bound = std::chrono::steady_clock::now() + window;
        while(!((accepted && dialed) || dial_failed) && std::chrono::steady_clock::now() < handshake_bound)
            io.poll();
    }

    void send_and_await(const std::vector<std::byte> &frame, std::chrono::seconds window)
    {
        dialed->send(std::span<const std::byte>{frame});
        auto bound = std::chrono::steady_clock::now() + window;
        while(got.size() < frame.size() && !closed && std::chrono::steady_clock::now() < bound)
            io.poll();
    }
};

}

#endif
