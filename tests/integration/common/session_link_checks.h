#ifndef HPP_GUARD_TESTS_INTEGRATION_COMMON_SESSION_LINK_CHECKS_H
#define HPP_GUARD_TESTS_INTEGRATION_COMMON_SESSION_LINK_CHECKS_H

#include "plexus/io/message_info.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <string_view>

// Checks over a two-session link: a requester and a responder session with their own message forwarders
// (req_messages, resp_messages), whatever transport carries them.
namespace session_link_checks {

template<typename Link>
void require_complete(Link &l)
{
    REQUIRE(l.requester->status().is_complete());
    REQUIRE(l.responder->status().is_complete());
}

template<typename Link>
void require_established(Link &l)
{
    REQUIRE(l.requester->status().is_complete());
    REQUIRE(l.responder->status().is_complete());
    REQUIRE(l.requester->status().session_id() != 0);
    REQUIRE(l.responder->status().session_id() != 0);
}

template<typename Link>
void subscribe_responder(Link &l, std::string_view topic)
{
    REQUIRE(l.resp_messages.attach(l.responder->status().msg_peer(), topic));
    REQUIRE(l.req_messages.admission().attach_for_fanout(l.requester->status().msg_peer(), topic));
}

template<typename Link>
void subscribe_requester(Link &l, std::string_view topic)
{
    REQUIRE(l.req_messages.attach(l.requester->status().msg_peer(), topic));
    REQUIRE(l.resp_messages.admission().attach_for_fanout(l.responder->status().msg_peer(), topic));
}

// The opt-in 3-arg callback takes precedence over a 2-arg one already set on the session.
template<typename Session>
void capture_info(Session &s, plexus::io::message_info &got, bool &got_one, std::vector<std::string> &received)
{
    plexus::testing::inspect(s).hooks().on_message_with_info(
            [&got, &got_one, &received](std::string_view, std::span<const std::byte> d, const plexus::io::message_info &mi)
            {
                got     = mi;
                got_one = true;
                received.emplace_back(reinterpret_cast<const char *>(d.data()), d.size());
            });
}

}

#endif
