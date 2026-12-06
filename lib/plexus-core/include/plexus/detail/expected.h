#ifndef HPP_GUARD_PLEXUS_DETAIL_EXPECTED_H
#define HPP_GUARD_PLEXUS_DETAIL_EXPECTED_H

#include "plexus/detail/fail_closed.h"
#include "plexus/detail/expected_void.h"
#include "plexus/detail/expected_storage.h"

#include <memory>
#include <utility>
#include <type_traits>

namespace plexus::detail {

template<typename T, typename E>
class expected : private expected_storage<T, E>
{
public:
    constexpr expected(T val)
            : expected_storage<T, E>(std::in_place, std::move(val))
    {
    }

    template<typename U>
        requires(std::is_constructible_v<T, U> && !std::is_same_v<std::remove_cvref_t<U>, expected>)
    constexpr explicit(!std::is_convertible_v<U, T>) expected(U &&val)
            : expected_storage<T, E>(std::in_place, std::forward<U>(val))
    {
    }

    constexpr expected(unexpected<E> err)
            : expected_storage<T, E>(unexpect, std::move(err.value))
    {
    }

    template<typename... Args>
    constexpr explicit expected(unexpect_t, Args &&...args)
            : expected_storage<T, E>(unexpect, std::forward<Args>(args)...)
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

    constexpr T &operator*() &
    {
        return value();
    }

    constexpr const T &operator*() const &
    {
        return value();
    }

    constexpr T &&operator*() &&
    {
        return std::move(*this).value();
    }

    constexpr const T &&operator*() const &&
    {
        return std::move(*this).value();
    }

    constexpr T *operator->()
    {
        return std::addressof(value());
    }

    constexpr const T *operator->() const
    {
        return std::addressof(value());
    }

    constexpr T &value() &
    {
        require(true, "expected: value() on an error");
        return this->m_value;
    }

    constexpr const T &value() const &
    {
        require(true, "expected: value() on an error");
        return this->m_value;
    }

    constexpr T &&value() &&
    {
        require(true, "expected: value() on an error");
        return std::move(this->m_value);
    }

    constexpr const T &&value() const &&
    {
        require(true, "expected: value() on an error");
        return std::move(this->m_value);
    }

    constexpr E &error() &
    {
        require(false, "expected: error() on a value");
        return this->m_error;
    }

    constexpr const E &error() const &
    {
        require(false, "expected: error() on a value");
        return this->m_error;
    }

    constexpr E &&error() &&
    {
        require(false, "expected: error() on a value");
        return std::move(this->m_error);
    }

    constexpr const E &&error() const &&
    {
        require(false, "expected: error() on a value");
        return std::move(this->m_error);
    }

    template<typename U>
    constexpr T value_or(U &&fallback) const &
    {
        return has_value() ? this->m_value : static_cast<T>(std::forward<U>(fallback));
    }

    template<typename U>
    constexpr T value_or(U &&fallback) &&
    {
        return has_value() ? std::move(this->m_value) : static_cast<T>(std::forward<U>(fallback));
    }

private:
    constexpr void require(bool engaged, const char *what) const
    {
        if(this->m_has_value != engaged)
            fail_closed(what);
    }
};

}

#endif
