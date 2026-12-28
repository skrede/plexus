#include "test_session_gate_common.h"

#include "plexus/io/peer_kind.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

using namespace session_gate_fixture;

namespace {

struct admission_teardown_acceptor : pre_handshake_acceptor
{
    explicit admission_teardown_acceptor(bool admits)
            : pre_handshake_acceptor()
    {
        messages.demand().record(ctx.node_name, k_topic);
        plexus::testing::inspect(*subject).hooks().on_admit_complete(
                [this, admits](const plexus::node_id &, plexus::io::peer_kind)
                {
                    subject->tear_down();
                    return admits;
                });
    }

    void check_closed()
    {
        CHECK(edges.empty());
        CHECK(subject->pending().closing());
        CHECK_FALSE(subject->status().is_complete());
        CHECK(subject->pending().count() == 0);
        CHECK(messages.attach(subject->status().msg_peer(), k_topic));
    }
};

}

TEST_CASE("session teardown: an admission hook that tears the session down and admits it leaves it closed", "[integration][session_teardown]")
{
    admission_teardown_acceptor f{true};

    f.hear(handshake_request_frame());

    f.check_closed();
}

TEST_CASE("session teardown: an admission hook that tears the session down and refuses it starts no demotion", "[integration][session_teardown]")
{
    admission_teardown_acceptor f{false};

    f.hear(handshake_request_frame());

    f.check_closed();
}
