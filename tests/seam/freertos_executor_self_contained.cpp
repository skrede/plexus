#include "plexus/freertos/freertos_executor.h"

int main()
{
    plexus::freertos::freertos_executor ex;
    ex.drain();
    return 0;
}
