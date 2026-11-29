#ifndef HPP_GUARD_TESTS_SEAM_HOST_UART_DRIVER_H
#define HPP_GUARD_TESTS_SEAM_HOST_UART_DRIVER_H

#include "host_uart_shim.h"

// Host stand-in for the rest of ESP-IDF's driver/uart.h (esp_driver_uart/include/driver/uart.h) that the example
// transports call, so a seam test drives them unchanged. On target the real driver header is bound instead.
#if !defined(ESP_PLATFORM)

    #include "plexus/freertos/detail/freertos_host_shim.h"

    #include <cstdint>

using esp_err_t = std::int32_t;

inline constexpr esp_err_t ESP_OK = 0;

inline constexpr uart_port_t UART_NUM_0          = 0;
inline constexpr uart_port_t UART_NUM_1          = 1;
inline constexpr std::int32_t UART_PIN_NO_CHANGE = -1;

enum uart_word_length_t : std::int32_t
{
    UART_DATA_8_BITS = 0x3
};

enum uart_parity_t : std::int32_t
{
    UART_PARITY_DISABLE = 0x0
};

enum uart_stop_bits_t : std::int32_t
{
    UART_STOP_BITS_1 = 0x1
};

enum uart_hw_flowcontrol_t : std::int32_t
{
    UART_HW_FLOWCTRL_DISABLE = 0x0
};

enum uart_sclk_t : std::int32_t
{
    UART_SCLK_DEFAULT = 0
};

struct uart_config_t
{
    std::int32_t baud_rate;
    uart_word_length_t data_bits;
    uart_parity_t parity;
    uart_stop_bits_t stop_bits;
    uart_hw_flowcontrol_t flow_ctrl;
    std::uint8_t rx_flow_ctrl_thresh;
    uart_sclk_t source_clk;
    struct
    {
        std::uint32_t allow_pd : 1;
        std::uint32_t backup_before_sleep : 1;
    } flags;
};

namespace plexus::test {

struct host_uart_driver_state
{
    std::int32_t installs;
    std::int32_t deletes;
};

inline host_uart_driver_state &uart_driver_fixture()
{
    static host_uart_driver_state state{};
    return state;
}

inline void reset_uart_driver_fixture()
{
    reset_uart_fixture();
    uart_driver_fixture() = host_uart_driver_state{};
}

}

inline esp_err_t uart_param_config(uart_port_t, const uart_config_t *)
{
    return ESP_OK;
}

inline esp_err_t uart_set_pin(uart_port_t, std::int32_t, std::int32_t, std::int32_t, std::int32_t)
{
    return ESP_OK;
}

inline esp_err_t uart_driver_install(uart_port_t, std::int32_t, std::int32_t, std::int32_t, QueueHandle_t *, std::int32_t)
{
    ++plexus::test::uart_driver_fixture().installs;
    return ESP_OK;
}

inline esp_err_t uart_driver_delete(uart_port_t)
{
    ++plexus::test::uart_driver_fixture().deletes;
    return ESP_OK;
}

#endif

#endif
