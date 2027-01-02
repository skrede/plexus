// A forwarded request whose handler DEFERS its reply must route the reply back to ITS OWN requester, not
// to whichever request most recently ran. The reply context is bound per dispatch (captured by value into
// the reply closure), so two interleaved forwarded requests — both deferred, then answered in order — each
// re-address the forwarded reply to the correct origin with the correct correlation_id. A shared single-slot
// reply-origin would route both replies to the second requester; this pins that it does not.

#include "test_procedure_forwarder_common.h"

#include "plexus/node_id.h"

using namespace procedure_forwarder_fixture;
using plexus::node_id;

namespace {

node_id id_of(std::uint8_t base)
{
    node_id id{};
    for(std::size_t i = 0; i < id.size(); ++i)
        id[i] = static_cast<std::byte>(base + i);
    return id;
}

std::uint64_t reply_correlation(std::span<const std::byte> forwarded_frame)
{
    const auto inner = forwarded_frame.subspan(plexus::wire::header_size);
    auto decoded     = plexus::wire::decode_rpc_response(inner);
    return decoded ? decoded->header.correlation_id : 0;
}

struct relay_rig
{
    relay_rig()
            : bus{}
            , ex{bus}
            , sink{}
            , relay{ex, k_long_deadline, sink}
            , arrival_tx{ex}
            , arrival_cap{ex}
            , arrival(make_peer(arrival_tx, arrival_cap, "upstream"))
    {
    }

    inproc_bus<> bus;
    inproc_executor<> ex;
    plexus::log::null_logger sink;
    procedure_forwarder relay;
    inproc_channel<> arrival_tx;
    capture arrival_cap;
    procedure_forwarder::peer arrival;
};

}

TEST_CASE_METHOD(relay_rig,
                 "procedure_forwarder deferred reply: two interleaved forwarded requests each route back to their "
                 "own requester",
                 "[procedure][forward][deferred]")
{
    // The engine seam a forwarded reply leaves through: record (destination, frame) per emission.
    std::vector<std::pair<node_id, std::vector<std::byte>>> forwarded;
    relay.on_forward_rpc(
            [&](const node_id &dest, std::span<const std::byte> frame)
            {
                forwarded.emplace_back(dest, std::vector<std::byte>(frame.begin(), frame.end()));
                return true;
            });

    // A handler that DEFERS: it moves its reply out to answer later, holding no reference to relay state.
    std::vector<procedure_forwarder::reply_fn> deferred;
    relay.serve("svc", [&](std::span<const std::byte>, procedure_forwarder::reply_fn &reply) { deferred.push_back(std::move(reply)); });

    const node_id origin_a = id_of(0xA0);
    const node_id origin_b = id_of(0xB0);

    relay.deliver_request(arrival, make_request_inner("svc", 100, "a"), /*session_id=*/0, &origin_a);
    relay.deliver_request(arrival, make_request_inner("svc", 200, "b"), /*session_id=*/0, &origin_b);
    REQUIRE(deferred.size() == 2u);

    deferred[0](rpc_status::success, {}); // answer request A
    deferred[1](rpc_status::success, {}); // answer request B

    REQUIRE(forwarded.size() == 2u);
    REQUIRE(forwarded[0].first == origin_a); // A's reply addressed to A's origin
    REQUIRE(reply_correlation(forwarded[0].second) == 100u);
    REQUIRE(forwarded[1].first == origin_b); // B's reply addressed to B's origin
    REQUIRE(reply_correlation(forwarded[1].second) == 200u);
}

TEST_CASE_METHOD(relay_rig, "procedure_forwarder deferred reply: a forwarded answer leaves although the peer its request came through is gone", "[procedure][forward][deferred]")
{
    std::vector<node_id> answered;
    relay.on_forward_rpc(
            [&](const node_id &dest, std::span<const std::byte>)
            {
                answered.push_back(dest);
                return true;
            });
    procedure_forwarder::reply_fn kept;
    relay.serve("svc", [&](std::span<const std::byte>, procedure_forwarder::reply_fn &reply) { kept = std::move(reply); });
    const node_id origin = id_of(0xA0);
    relay.deliver_request(arrival, make_request_inner("svc", 100, "a"), /*session_id=*/0, &origin);

    relay.detach_all(arrival);
    kept(rpc_status::success, {});
    CHECK(answered == std::vector<node_id>{origin});
}

namespace {

// A provider whose handler keeps every reply. Each requester's channel lives in a cell of its own, so the next requester
// of that cell has the channel address of the one before.
struct kept_replies
{
    kept_replies()
            : bus{}
            , ex{bus}
            , sink{}
            , provider{ex, k_long_deadline, sink}
            , cells{}
            , kept{}
    {
        provider.serve("svc", [this](std::span<const std::byte>, procedure_forwarder::reply_fn &reply) { kept.push_back(std::move(reply)); });
    }

    void request(std::size_t cell, capture &requester, std::uint64_t correlation)
    {
        if(!cells[cell])
            cells[cell].emplace(ex);
        provider.deliver_request(make_peer(*cells[cell], requester, "requester-" + std::to_string(cell)), make_request_inner("svc", correlation, "x"));
    }

    void lose(std::size_t cell)
    {
        provider.detach_all({*cells[cell], "requester-" + std::to_string(cell)});
        cells[cell].reset();
    }

    void answer(std::size_t i)
    {
        kept.at(i)(rpc_status::success, {});
        ex.drain();
    }

    inproc_bus<> bus;
    inproc_executor<> ex;
    plexus::log::null_logger sink;
    procedure_forwarder provider;
    std::array<std::optional<inproc_channel<>>, 2> cells;
    std::vector<procedure_forwarder::reply_fn> kept;
};

}

TEST_CASE_METHOD(kept_replies, "procedure_forwarder deferred reply: an answer to a requester that is gone is dropped", "[procedure][deferred]")
{
    capture gone{ex};
    request(0, gone, 1);
    lose(0);

    answer(0);
    CHECK(gone.frames.empty());
}

TEST_CASE_METHOD(kept_replies, "procedure_forwarder deferred reply: an answer never reaches the requester that took the place of a lost one", "[procedure][deferred]")
{
    capture gone{ex};
    capture next{ex};
    request(0, gone, 1);
    lose(0);
    request(0, next, 1);

    answer(0);
    CHECK(gone.frames.empty());
    CHECK(next.frames.empty());

    answer(1);
    REQUIRE(next.frames.size() == 1u);
    CHECK(reply_correlation(next.frames[0]) == 1u);
}

TEST_CASE_METHOD(kept_replies, "procedure_forwarder deferred reply: the loss of one requester keeps the answers to the others", "[procedure][deferred]")
{
    capture gone{ex};
    capture other{ex};
    request(0, gone, 1);
    request(1, other, 2);
    request(1, other, 3);
    lose(0);

    answer(0);
    answer(2);
    answer(1);
    CHECK(gone.frames.empty());
    REQUIRE(other.frames.size() == 2u);
    CHECK(reply_correlation(other.frames[0]) == 3u);
    CHECK(reply_correlation(other.frames[1]) == 2u);
}
