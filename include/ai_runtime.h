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
/* Idle synchronized boundary only. 0 grant, 1 unchanged/denied, -1 error (exit worker). */
int32_t air_stage_reserve_mib(AirStageGate *gate, uint64_t requested_mib, uint64_t metal_bytes);
void air_stage_close(AirStageGate *gate);
/* Estimate next buffer size from completed lease duration (same units as target).
   Stateless, opt-in, bounded adjustment; limit == 0 returns 0. */
uint32_t air_stage_next_chunk(uint32_t current, uint64_t elapsed, uint64_t target, uint32_t limit);
#ifdef __cplusplus
}
#endif
#endif
