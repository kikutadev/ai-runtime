#ifndef AI_RUNTIME_H
#define AI_RUNTIME_H
#include <stdbool.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct AirStageGate AirStageGate;
/* One handle per engine thread. NULL indicates failure. */
AirStageGate *air_stage_open(void);
/* 0 acquired, 1 busy (nonblocking only), -1 error. */
int32_t air_stage_acquire(AirStageGate *gate, bool nonblocking);
/* Call only after GPU work has completed. 0 success, -1 error. */
int32_t air_stage_release(AirStageGate *gate);
void air_stage_close(AirStageGate *gate);
#ifdef __cplusplus
}
#endif
#endif
