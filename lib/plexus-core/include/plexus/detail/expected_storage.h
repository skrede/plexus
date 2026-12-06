#ifndef HPP_GUARD_PLEXUS_DETAIL_EXPECTED_STORAGE_H
#define HPP_GUARD_PLEXUS_DETAIL_EXPECTED_STORAGE_H

#include <memory>
#include <utility>
#include <type_traits>

namespace plexus::detail {

template<typename E>
struct unexpected
{
    E value;

    explicit constexpr unexpected(E e)
            : value(std::move(e))
    {
    }
};

struct unexpect_t
{
    explicit unexpect_t() = default;
};

inline constexpr unexpect_t unexpect{};

template<typename T, typename E>
concept trivially_copyable_alternatives = std::is_trivially_copyable_v<T> && std::is_trivially_copyable_v<E>;

template<typename T, typename E>
class expected_storage
{
public:
    template<typename... Args>
    constexpr explicit expected_storage(std::in_place_t, Args &&...args)
            : m_has_value(true)
            , m_value(std::forward<Args>(args)...)
    {
    }

    template<typename... Args>
    constexpr explicit expected_storage(unexpect_t, Args &&...args)
            : m_has_value(false)
            , m_error(std::forward<Args>(args)...)
    {
    }

    constexpr expected_storage(const expected_storage &)
        requires trivially_copyable_alternatives<T, E>
    = default;

    constexpr expected_storage(const expected_storage &other)
        requires(!trivially_copyable_alternatives<T, E> && std::is_copy_constructible_v<T> && std::is_copy_constructible_v<E>)
            : m_has_value(other.m_has_value)
    {
        construct_from(other);
    }

    constexpr expected_storage(expected_storage &&)
        requires trivially_copyable_alternatives<T, E>
    = default;

    constexpr expected_storage(expected_storage &&other) noexcept(std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_constructible_v<E>)
        requires(!trivially_copyable_alternatives<T, E> && std::is_move_constructible_v<T> && std::is_move_constructible_v<E>)
            : m_has_value(other.m_has_value)
    {
        construct_from(std::move(other));
    }

    constexpr expected_storage &operator=(const expected_storage &)
        requires trivially_copyable_alternatives<T, E>
    = default;

    constexpr expected_storage &operator=(const expected_storage &other)
        requires(!trivially_copyable_alternatives<T, E> && std::is_copy_assignable_v<T> && std::is_copy_assignable_v<E> && std::is_copy_constructible_v<T> &&
                 std::is_copy_constructible_v<E>)
    {
        assign_from(other);
        return *this;
    }

    constexpr expected_storage &operator=(expected_storage &&)
        requires trivially_copyable_alternatives<T, E>
    = default;

    constexpr expected_storage &operator=(expected_storage &&other) noexcept(std::is_nothrow_move_assignable_v<T> && std::is_nothrow_move_assignable_v<E>)
        requires(!trivially_copyable_alternatives<T, E> && std::is_move_assignable_v<T> && std::is_move_assignable_v<E> && std::is_move_constructible_v<T> &&
                 std::is_move_constructible_v<E>)
    {
        assign_from(std::move(other));
        return *this;
    }

    constexpr ~expected_storage()
        requires(std::is_trivially_destructible_v<T> && std::is_trivially_destructible_v<E>)
    = default;

    constexpr ~expected_storage()
    {
        if(m_has_value)
            std::destroy_at(std::addressof(m_value));
        else
            std::destroy_at(std::addressof(m_error));
    }

protected:
    bool m_has_value;
    union
    {
        T m_value;
        E m_error;
    };

private:
    template<typename Other>
    constexpr void construct_from(Other &&other)
    {
        if(m_has_value)
            std::construct_at(std::addressof(m_value), std::forward<Other>(other).m_value);
        else
            std::construct_at(std::addressof(m_error), std::forward<Other>(other).m_error);
    }

    template<typename Other>
    constexpr void assign_from(Other &&other)
    {
        if(m_has_value && other.m_has_value)
            m_value = std::forward<Other>(other).m_value;
        else if(!m_has_value && !other.m_has_value)
            m_error = std::forward<Other>(other).m_error;
        else if(other.m_has_value)
            reinit(m_error, m_value, std::forward<Other>(other).m_value);
        else
            reinit(m_value, m_error, std::forward<Other>(other).m_error);
        m_has_value = other.m_has_value;
    }

    // [expected.object.assign]: the incoming alternative is built aside before the engaged one is destroyed, so a throwing
    // constructor leaves the old alternative engaged and the final move cannot fail.
    template<typename Old, typename New, typename Arg>
    static constexpr void reinit(Old &old, New &fresh, Arg &&arg)
    {
        static_assert(std::is_nothrow_move_constructible_v<New>, "expected: switching alternatives needs a nothrow move constructor");
        New aside(std::forward<Arg>(arg));
        std::destroy_at(std::addressof(old));
        std::construct_at(std::addressof(fresh), std::move(aside));
    }
};

}

#endif
