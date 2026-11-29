#ifndef HPP_GUARD_EXAMPLES_MCU_ESP_IDF_MAIN_UART_POLICY_H
#define HPP_GUARD_EXAMPLES_MCU_ESP_IDF_MAIN_UART_POLICY_H

#include "plexus/freertos/uart_channel.h"
#include "plexus/freertos/freertos_timer.h"
#include "plexus/freertos/mcu_byte_owner.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/policy.h"
#include "plexus/executor_verbs.h"

namespace example {

// The Policy triple mirroring freertos_policy exactly, EXCEPT byte_channel_type binds to
// the real plexus::freertos::uart_channel (the stub is swapped out for the live serial leaf).
struct uart_policy : plexus::executor_verbs<plexus::freertos::freertos_executor>
{
    using byte_channel_type = plexus::freertos::uart_channel;
    using timer_type        = plexus::freertos::freertos_timer;
    using byte_owner        = plexus::freertos::mcu_byte_owner;
};

static_assert(plexus::Policy<uart_policy>,
              "uart_policy must satisfy Policy — check the channel/timer/post() seam");

}

#endif
