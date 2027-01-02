#include "test_dtls_fragmentation_common.h"

#include <memory>
#include <vector>
#include <cstddef>
#include <utility>

using namespace dtls_fragmentation_fixture;

TEST_CASE("dtls.fragment: a channel closed while it splits a message reads no more of it", "[dtls][fragment]")
{
    pdt::identity_fixture srv("fragclose_srv");
    pdt::identity_fixture cli("fragclose_cli");
    frag_link l(srv, cli, /*max_payload=*/8u * 1024u * 1024u);
    l.handshake();
    REQUIRE(l.client_complete);
    REQUIRE(l.server_complete);

    // The first message leaves no room for the whole of the second. The refusal of a datagram closes the channel, and
    // the owner of the message lets go of it.
    constexpr std::size_t k_size = 5 * 1024 * 1024;
    auto message                 = std::make_unique<std::vector<std::byte>>(ramp(k_size));
    std::size_t refused          = 0;
    l.client_sock.on_error(
            [&](pio::io_error e)
            {
                CHECK(e == pio::io_error::would_block);
                ++refused;
                l.client_ch->close();
                message.reset();
            });
    l.client_ch->send(ramp(k_size));
    REQUIRE(refused == 0);
    l.client_ch->send(*message);

    CHECK(refused == 1);
    CHECK_FALSE(message);
    CHECK_FALSE(l.client_ch->is_open());
}
