#pragma once
#include "dualtrade/ws_orders.hpp"

namespace dt {
void ws_cycle(const Market&, const Keys&, int count,unsigned sources=1,WsLoopOptions loop={});
}
