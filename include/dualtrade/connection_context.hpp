#pragma once
#if defined(DT_BUILD_LOOPBACK) || defined(DT_LIMITS_LOOPBACK) || defined(DT_CONTEXT_LOOPBACK)
#error "Incompatible production connection_context policy"
#endif
#define DT_CONTEXT_PRODUCTION 1
#include "../../src/tls.hpp"
