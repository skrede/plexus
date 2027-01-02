#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_LOCAL_DECLARATIONS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_LOCAL_DECLARATIONS_H

#include "plexus/io/detail/demand_book.h"

#include "plexus/wire/topic_declaration.h"

#include <list>
#include <string>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io::detail {

// Every topic this node declared, in the shape a peer is told about it. The replay a session runs on connect reads
// these copies, not the registry, whose producer_type_name borrows the publisher's option storage.
class local_declarations
{
public:
    local_declarations()
            : m_declarations()
    {
    }

    local_declarations(const local_declarations &)            = delete;
    local_declarations &operator=(const local_declarations &) = delete;

    // A re-declare replaces the stored declaration, so the replay emits one declaration per declared topic.
    const wire::topic_declaration &remember(std::string_view fqn, std::uint64_t hash, std::optional<std::uint64_t> type_id, std::string_view type_name)
    {
        wire::topic_declaration td{hash, type_id.value_or(0), std::string{fqn}, std::string{type_name}, state_of(type_id, type_name)};
        for(auto &existing : m_declarations)
            if(existing.topic_hash == hash)
                return existing = std::move(td);
        return m_declarations.emplace_back(std::move(td));
    }

    template<typename Fn>
    void for_each(Fn fn) const
    {
        for(const auto &declaration : m_declarations)
            fn(declaration);
    }

private:
    // A list, because a send of one declaration may end a session, and a call that ends with it may declare a topic.
    std::list<wire::topic_declaration> m_declarations;
};

}

#endif
