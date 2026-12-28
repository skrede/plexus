#include "test_session_gate_common.h"

#include "plexus/io/lifecycle_event.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>

using namespace session_gate_fixture;
using plexus::io::lifecycle_edge;
using edge_list = std::vector<lifecycle_edge>;

namespace {

struct edge_teardown_acceptor : pre_handshake_acceptor
{
    explicit edge_teardown_acceptor(lifecycle_edge on)
            : pre_handshake_acceptor()
    {
        plexus::testing::inspect(*subject).hooks().on_lifecycle(
                [this, on](const plexus::io::lifecycle_event &e)
                {
                    edges.push_back(e.edge);
                    if(e.edge == on)
                        subject->tear_down();
                });
    }
};

}

TEST_CASE("session teardown: a connected edge that tears the session down is followed by no ready", "[integration][session_teardown]")
{
    edge_teardown_acceptor f{lifecycle_edge::connected};

    f.hear(handshake_request_frame());

    CHECK(f.edges == edge_list{lifecycle_edge::connected, lifecycle_edge::disconnected});
    CHECK_FALSE(f.subject->status().is_complete());
}

TEST_CASE("session teardown: a reconnected edge that tears the session down is followed by no ready", "[integration][session_teardown]")
{
    edge_teardown_acceptor f{lifecycle_edge::reconnected};
    f.ctx.has_ever_connected = true;

    f.hear(handshake_request_frame());

    CHECK(f.edges == edge_list{lifecycle_edge::reconnected, lifecycle_edge::disconnected});
    CHECK_FALSE(f.subject->status().is_complete());
}

TEST_CASE("session teardown: a connected edge that tears the session down replays no subscribe", "[integration][session_teardown]")
{
    edge_teardown_acceptor f{lifecycle_edge::connected};
    f.messages.demand().record(f.ctx.node_name, k_topic);

    f.hear(handshake_request_frame());

    CHECK(f.edges == edge_list{lifecycle_edge::connected, lifecycle_edge::disconnected});
    CHECK(f.subject->subscribes().idle());
    // A subscribe replayed after the teardown keeps the topic taken for this peer, so its next session would send none.
    CHECK(f.messages.attach(f.subject->status().msg_peer(), k_topic));
}
