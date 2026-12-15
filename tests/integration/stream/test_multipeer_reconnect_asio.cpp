#include "test_multipeer_reconnect_asio_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace multipeer_asio_fixture;

namespace {

constexpr std::size_t k_n = 3;

bool dropped_slots_redialed(multipeer_net &net, const std::array<std::uint64_t, k_n> &epoch, std::size_t dropped)
{
    for(std::size_t i = 0; i < dropped; ++i)
        if(!(net.a.sessions().directory().is_connected(net.peer(i).id) && net.a.sessions().directory().session_for(net.peer(i).id)->status().session_id() != epoch[i]))
            return false;
    return true;
}

void require_redialed(multipeer_net &net, const std::array<std::uint64_t, k_n> &epoch, std::size_t dropped)
{
    for(std::size_t i = 0; i < dropped; ++i)
    {
        REQUIRE(net.a.sessions().directory().is_connected(net.peer(i).id));
        REQUIRE(net.a.sessions().directory().session_for(net.peer(i).id)->status().session_id() != epoch[i]);
        REQUIRE(net.a.sessions().directory().attempt_count(net.peer(i).id) == 0);
    }
}

// Survivors: never dropped, so never re-dialed — epoch and attempt_count hold.
void require_undisturbed(multipeer_net &net, const std::array<std::uint64_t, k_n> &epoch, const std::array<std::uint32_t, k_n> &attempts, std::size_t dropped)
{
    for(std::size_t i = dropped; i < epoch.size(); ++i)
    {
        REQUIRE(net.a.sessions().directory().is_connected(net.peer(i).id));
        REQUIRE(net.a.sessions().directory().session_for(net.peer(i).id)->status().session_id() == epoch[i]);
        REQUIRE(net.a.sessions().directory().attempt_count(net.peer(i).id) == attempts[i]);
    }
}

}

TEST_CASE("multipeer asio: concurrent real socket closes re-dial each dropped slot independently; "
          "survivors are undisturbed over real TCP",
          "[integration][multipeer][asio]")
{
    constexpr int k_iterations      = 30;
    constexpr std::size_t k_dropped = 2;
    int proven                      = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        multipeer_net net(k_n);
        net.pump_until([&] { return net.all_connected(); });
        REQUIRE(net.all_connected());

        std::array<std::uint64_t, k_n> epoch{};
        std::array<std::uint32_t, k_n> attempts{};
        for(std::size_t i = 0; i < k_n; ++i)
        {
            epoch[i]    = net.a.sessions().directory().session_for(net.peer(i).id)->status().session_id();
            attempts[i] = net.a.sessions().directory().attempt_count(net.peer(i).id);
        }

        // Concurrent drop: close K accepted sockets back-to-back. The dialer's read
        // loops surface each FIN -> on_error -> the slot's driver re-dials (production
        // route; no hand-injected established-drop call).
        for(std::size_t i = 0; i < k_dropped; ++i)
            net.peer(i).drop();

        // Each dropped slot re-handshakes a FRESH epoch on its own backoff.
        net.pump_until([&] { return dropped_slots_redialed(net, epoch, k_dropped); });
        net.settle();

        require_redialed(net, epoch, k_dropped);
        require_undisturbed(net, epoch, attempts, k_dropped);
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
