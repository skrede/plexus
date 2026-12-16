#include "test_tls_large_payload_common.h"

using namespace tls_large_payload_fixture;

TEST_CASE("tls.large: a 16 MB single frame round-trips byte-identically over a live mutual-TLS "
          "loopback pair, looped",
          "[tls][envelope16]")
{
    identity_fixture server_id("srv");
    identity_fixture client_id("cli");

    constexpr std::size_t k_payload = 16u * 1024u * 1024u;
    constexpr std::size_t k_ceiling = 20u * 1024u * 1024u;
    constexpr std::size_t k_budget  = 48u * 1024u * 1024u;
    constexpr std::size_t k_outbox  = k_ceiling + 4u * 1024u * 1024u;

    const auto body  = ramp_payload(k_payload);
    const auto frame = unidirectional_frame(body);

    constexpr int k_iterations = 2;
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        tls_loopback_pair pair{server_id, client_id, {.ceiling = k_ceiling, .budget = k_budget, .outbox = k_outbox}};
        pair.await_handshake(std::chrono::seconds(5));
        REQUIRE_FALSE(pair.dial_failed);
        REQUIRE(pair.accepted != nullptr);
        REQUIRE(pair.dialed != nullptr);

        pair.send_and_await(frame, std::chrono::seconds(20));

        REQUIRE_FALSE(pair.closed.has_value()); // the receive ceiling admitted the encrypted 16 MB frame
        REQUIRE(pair.got.size() == frame.size());
        REQUIRE(pair.got == frame); // byte-equal reassembly over the secure channel
        const auto delivered_body = std::span<const std::byte>{pair.got}.subspan(wire::header_size);
        REQUIRE(std::equal(delivered_body.begin(), delivered_body.end(), body.begin()));
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
