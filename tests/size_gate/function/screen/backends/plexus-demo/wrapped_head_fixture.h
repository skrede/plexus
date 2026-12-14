#ifndef HPP_GUARD_TESTS_SIZE_GATE_FUNCTION_SCREEN_BACKENDS_PLEXUS_DEMO_WRAPPED_HEAD_FIXTURE_H
#define HPP_GUARD_TESTS_SIZE_GATE_FUNCTION_SCREEN_BACKENDS_PLEXUS_DEMO_WRAPPED_HEAD_FIXTURE_H

#include <cstdint>

namespace plexus::demo {

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires(sizeof(Policy) > 0)
class wrapped
{
public:
    std::uint32_t over_on_screen(std::uint32_t value);
    std::uint32_t within_on_screen(std::uint32_t value);
};

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires(sizeof(Policy) > 0)
std::uint32_t wrapped<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::over_on_screen(std::uint32_t value)
{
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    return value;
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires(sizeof(Policy) > 0)
std::uint32_t wrapped<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::within_on_screen(std::uint32_t value)
{
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    return value;
}

}

#endif
