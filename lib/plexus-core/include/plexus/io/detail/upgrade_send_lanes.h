#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_UPGRADE_SEND_LANES_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_UPGRADE_SEND_LANES_H

#include "plexus/io/detail/lane_holders.h"

#include "plexus/io/companion_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/demand_transition.h"

#include "plexus/detail/compat.h"

#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <string_view>

// Inside plexus::io::detail, plexus::detail must be fully qualified — io::detail shadows it.
namespace plexus::io::detail {

// A publisher's one lane for a topic: one channel over its own ring, which every holder reads, so one publish writes it
// once. It lives while an offered peer or the node's own subscriber holds it. fits(bytes) is the minting medium's route
// predicate: true when a message rides the lane, false when it falls back to the wire.
template<typename Channel>
struct send_lane
{
    std::string fqn;
    std::uint32_t self_holds;
    std::vector<lane_holder> holders;
    std::unique_ptr<Channel> channel;
    plexus::detail::move_only_function<bool(std::size_t)> fits;
    plexus::detail::move_only_function<bool(reader_claim)> place;
};

template<typename Channel>
using send_lanes = std::vector<send_lane<Channel>>;

template<typename Channel>
send_lane<Channel> *find_send_lane(send_lanes<Channel> &lanes, std::string_view fqn)
{
    const auto it = std::ranges::find(lanes, fqn, &send_lane<Channel>::fqn);
    return it == lanes.end() ? nullptr : &*it;
}

template<typename Channel>
const send_lane<Channel> *find_send_lane(const send_lanes<Channel> &lanes, std::string_view fqn)
{
    return find_send_lane(const_cast<send_lanes<Channel> &>(lanes), fqn);
}

template<typename Channel>
bool offered(const send_lanes<Channel> &lanes, std::string_view node_name, std::string_view fqn)
{
    const send_lane<Channel> *lane = find_send_lane(lanes, fqn);
    return lane != nullptr && std::ranges::find(lane->holders, node_name, &lane_holder::node_name) != lane->holders.end();
}

// The lane's channel, or with self_only set, its channel only while the node's own subscriber holds it.
template<typename Channel>
Channel *send_lane_channel(const send_lanes<Channel> &lanes, std::string_view fqn, bool self_only)
{
    const send_lane<Channel> *lane = find_send_lane(lanes, fqn);
    return lane == nullptr || (self_only && lane->self_holds == 0) ? nullptr : lane->channel.get();
}

// The lane's channel for a holder that answered ready, and whether this message fits it; with no lane the pair keeps the
// wire. Taken mutably: fits is a move_only_function with a non-const call operator.
template<typename Channel>
lane_route<Channel> route_send_lane(send_lanes<Channel> &lanes, std::string_view node_name, std::string_view fqn, std::size_t bytes)
{
    send_lane<Channel> *lane  = find_send_lane(lanes, fqn);
    const lane_holder *holder = lane == nullptr ? nullptr : find_holder(lane->holders, node_name);
    if(holder == nullptr || !holder->ready)
        return {.lane = nullptr, .fits = false, .reader = k_no_reader};
    return {.lane = lane->channel.get(), .fits = lane->fits && lane->fits(bytes), .reader = holder->reader};
}

// The coordinator's send-lane bodies, befriended as one. Every path that destroys a lane goes through release.
struct upgrade_send_lanes
{
    // A declined gate retains nothing and returns its reason.
    template<typename Coordinator>
    static fallback_reason ensure(Coordinator &c, std::string_view fqn)
    {
        if(!c.m_mint_cb || find_send_lane(c.m_send, fqn) != nullptr)
            return fallback_reason::none;
        auto minted = c.m_mint_cb(fqn);
        if(!minted.channel)
            return minted.reason;
        c.m_send.push_back(
                {.fqn = std::string{fqn}, .self_holds = 0, .holders = {}, .channel = std::move(minted.channel), .fits = std::move(minted.fits), .place = std::move(minted.place)});
        return fallback_reason::none;
    }

    template<typename Channel>
    static void hold(send_lane<Channel> &lane, std::string_view node_name)
    {
        if(find_holder(lane.holders, node_name) == nullptr)
            lane.holders.push_back({.node_name = std::string{node_name}, .reader = k_no_reader, .ready = false, .placed = false});
    }

    // A minted lane serves every peer still waiting for it; each was answered before the lane existed, so it is offered
    // now. An offer may end sessions: all of them hold the lane before the first, and one that has left is skipped.
    template<typename Coordinator>
    static void offer_waiting(Coordinator &c, std::string_view fqn)
    {
        const std::vector<std::string> waiting = c.m_retry.take_waiting(fqn, demand_role::publisher);
        for(const std::string &node_name : waiting)
            hold(*find_send_lane(c.m_send, fqn), node_name);
        for(const std::string &node_name : waiting)
            if(c.m_companion_send_cb && offered(c.m_send, node_name, fqn))
                c.m_companion_send_cb(node_name, fqn, companion_event::offered, k_no_reader);
    }

    // The peer becomes an offered holder before its subscribe response can offer the lane.
    template<typename Coordinator>
    static fallback_reason join(Coordinator &c, std::string_view node_name, std::string_view fqn)
    {
        const fallback_reason reason = ensure(c, fqn);
        auto *lane                   = find_send_lane(c.m_send, fqn);
        if(lane == nullptr)
            return reason;
        hold(*lane, node_name);
        offer_waiting(c, fqn);
        return fallback_reason::none;
    }

    // The hook forgets the channel everywhere it is recorded while the channel still lives; only then is it destroyed.
    template<typename Coordinator>
    static void release(Coordinator &c, std::string_view fqn)
    {
        const auto it = std::ranges::find(c.m_send, fqn, &send_lane<typename Coordinator::channel_type>::fqn);
        if(it == c.m_send.end())
            return;
        const std::unique_ptr<typename Coordinator::channel_type> channel = std::move(it->channel);
        c.m_send.erase(it);
        if(c.m_lane_released_cb)
            c.m_lane_released_cb(*channel);
    }

    template<typename Coordinator>
    static void release_if_unheld(Coordinator &c, std::string_view fqn)
    {
        const auto *lane = find_send_lane(c.m_send, fqn);
        if(lane != nullptr && lane->holders.empty() && lane->self_holds == 0)
            release(c, fqn);
    }

    template<typename Coordinator>
    static void leave(Coordinator &c, std::string_view node_name, std::string_view fqn)
    {
        if(auto *lane = find_send_lane(c.m_send, fqn))
            std::erase_if(lane->holders, [&](const lane_holder &h) { return h.node_name == node_name; });
        release_if_unheld(c, fqn);
    }

    // A dead peer's receive lanes and pending re-attempts go with it.
    template<typename Coordinator>
    static void forget_peer(Coordinator &c, std::string_view node_name)
    {
        c.m_retry.erase_peer(node_name);
        c.m_receive.erase(std::string{node_name});
        std::vector<std::string> held;
        for(const auto &lane : c.m_send)
            if(std::ranges::find(lane.holders, node_name, &lane_holder::node_name) != lane.holders.end())
                held.push_back(lane.fqn);
        for(const std::string &fqn : held)
            leave(c, node_name, fqn);
    }

    // The node's own subscriber holds the lane whatever the cross-process policy says; a declined mint is counted.
    template<typename Coordinator>
    static typename Coordinator::channel_type *hold_self(Coordinator &c, std::string_view fqn)
    {
        c.count_fallback(ensure(c, fqn));
        auto *lane = find_send_lane(c.m_send, fqn);
        if(lane == nullptr)
            return nullptr;
        ++lane->self_holds;
        offer_waiting(c, fqn);
        return send_lane_channel(c.m_send, fqn, true);
    }

    template<typename Coordinator>
    static void release_self(Coordinator &c, std::string_view fqn)
    {
        auto *lane = find_send_lane(c.m_send, fqn);
        if(lane == nullptr || lane->self_holds == 0)
            return;
        --lane->self_holds;
        release_if_unheld(c, fqn);
    }
};

}

#endif
