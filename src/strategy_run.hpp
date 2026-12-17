#pragma once
#include "dualtrade/runner.hpp"
#include "dualtrade/strategy.hpp"
namespace dt::strategy {
struct Options {
    MultiOptions lanes;
    Parameters params;
    std::string strategy,record;
    bool paper{},control{};
    unsigned warm_us{};
};
void run(std::span<const Symbol>,const Options&,const Keys*);
} // namespace dt::strategy
