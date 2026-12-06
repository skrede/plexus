#ifndef HPP_GUARD_TESTS_ORACLE_DESTRUCTION_PATHS_H
#define HPP_GUARD_TESTS_ORACLE_DESTRUCTION_PATHS_H

#include "oracle_policy.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <string_view>
#include <initializer_list>

namespace destruction {

enum class teardown : std::uint8_t
{
    close_then_destroy,
    destroy_without_close,
    destroy_peer_first
};

inline constexpr std::array<std::string_view, 3> k_teardown_names{"close then destroy", "destroy without close", "destroy the peer first"};

template<typename Subject, typename Peer>
void tear_down(teardown path, oracle::oracle_env &env, Subject &subject, Peer &peer)
{
    switch(path)
    {
        case teardown::close_then_destroy:
            subject.close_and_settle(env);
            subject.destroy();
            return;
        case teardown::destroy_without_close:
            subject.destroy();
            return;
        case teardown::destroy_peer_first:
            peer.close_and_settle(env);
            peer.destroy();
            subject.close_and_settle(env);
            subject.destroy();
            return;
    }
}

// The peer's on_closed starts the subject's close before it destroys the peer, so the peer still goes first.
template<typename Subject, typename Peer>
void tear_down_inside(teardown path, Subject &subject, Peer &peer)
{
    switch(path)
    {
        case teardown::close_then_destroy:
            subject.close_then_destroy([] {});
            return;
        case teardown::destroy_without_close:
            subject.destroy();
            return;
        case teardown::destroy_peer_first:
            peer.close_then_destroy([&subject] { subject.close_then_destroy([] {}); });
            return;
    }
}

// Runs out every timer a node could have armed: the handshake and dial timeouts are the longest, at five seconds.
inline void drain_and_age(oracle::oracle_env &env)
{
    env.ex.drain();
    for(std::int32_t i = 0; i < 120; ++i)
    {
        oracle::test_clock::advance(std::chrono::milliseconds(100));
        env.ex.drain();
    }
}

// A node never closed is destroyed only with its executor not run again (the lifetime contract in plexus/node.h), so
// that path ends the cell without a step; ASan still covers the teardown of the work it left queued.
template<typename... Stations>
void finish(teardown path, oracle::oracle_env &env, Stations &...stations)
{
    if(path != teardown::destroy_without_close)
        drain_and_age(env);
    for(const std::int32_t late : {stations.live().late...})
        REQUIRE(late == 0);
}

}

#endif
