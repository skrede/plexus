#include "test_tls_large_payload_common.h"

using namespace tls_large_payload_fixture;

// The opt-in raised ceiling pushes a single secure-stream message past 16 MB, the socket max-payload ceiling the
// field caps at, with the receive ceiling, aggregate budget and send outbox raised in the same constructor positions
// the 16 MB case uses. Big-memory test: iterations kept low. A position ramp in the body catches a reorder or
// corruption.
TEST_CASE("tls.large_past_field: a 32 MB single frame round-trips byte-identically over a live "
          "mutual-TLS loopback pair, exceeding the field's 16 MB socket ceiling, looped",
          "[tls][envelope16]")
{
    identity_fixture server_id("srv_past");
    identity_fixture client_id("cli_past");

    constexpr std::size_t k_payload = 32u * 1024u * 1024u; // > the field's 16 MB socket ceiling
    constexpr std::size_t k_ceiling = 36u * 1024u * 1024u;
    constexpr std::size_t k_budget  = 80u * 1024u * 1024u;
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

        pair.send_and_await(frame, std::chrono::seconds(30));

        REQUIRE_FALSE(pair.closed.has_value()); // the raised ceiling admitted the encrypted 32 MB frame
        REQUIRE(pair.got.size() == frame.size());
        REQUIRE(pair.got == frame); // byte-equal reassembly past the field's 16 MB ceiling
        const auto delivered_body = std::span<const std::byte>{pair.got}.subspan(wire::header_size);
        REQUIRE(std::equal(delivered_body.begin(), delivered_body.end(), body.begin()));
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
