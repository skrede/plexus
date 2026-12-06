#ifndef HPP_GUARD_PLEXUS_DETAIL_EXPECTED_VOID_H
#define HPP_GUARD_PLEXUS_DETAIL_EXPECTED_VOID_H

#include "plexus/detail/fail_closed.h"
#include "plexus/detail/expected_storage.h"

#include <utility>

namespace plexus::detail {

template<typename T, typename E>
class expected;

struct expected_void_value
{
};

template<typename E>
class expected<void, E> : private expected_storage<expected_void_value, E>
{
public:
    constexpr expected() noexcept
            : expected_storage<expected_void_value, E>(std::in_place)
    {
    }

    constexpr expected(unexpected<E> err)
            : expected_storage<expected_void_value, E>(unexpect, std::move(err.value))
    {
    }

    template<typename... Args>
    constexpr explicit expected(unexpect_t, Args &&...args)
            : expected_storage<expected_void_value, E>(unexpect, std::forward<Args>(args)...)
    {
    }

    constexpr explicit operator bool() const noexcept
    {
        return this->m_has_value;
    }

    constexpr bool has_value() const noexcept
    {
        return this->m_has_value;
    }

    constexpr E &error() &
    {
        require_error();
        return this->m_error;
    }

    constexpr const E &error() const &
    {
        require_error();
        return this->m_error;
    }

    constexpr E &&error() &&
    {
        require_error();
        return std::move(this->m_error);
    }

    constexpr const E &&error() const &&
    {
        require_error();
        return std::move(this->m_error);
    }

private:
    constexpr void require_error() const
    {
        if(this->m_has_value)
            fail_closed("expected: error() on a value");
    }
};

}

#endif
