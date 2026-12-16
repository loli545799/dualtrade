#pragma once
#include "dualtrade/orders.hpp"

namespace dt {
void ws_cycle(const Market&, const Keys&, int count,unsigned sources=1);
}
