#ifndef CODEX_NATIVE_PROBE_H
#define CODEX_NATIVE_PROBE_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

uint32_t codex_native_probe_abi_version(void);
/* Blocking build probe using process stdin/stdout; not a GUI embedding API. */
int32_t codex_native_probe_run_stdio(void);

#ifdef __cplusplus
}
#endif

#endif
