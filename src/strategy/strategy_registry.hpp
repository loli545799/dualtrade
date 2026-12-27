#pragma once
#include "../../strategies/twap_once.hpp"
#include "../../strategies/imbalance.hpp"

namespace dt::strategy {
using Registry=StrategyRegistry<Sample,TwapOnce,Imbalance>;
} // namespace dt::strategy
