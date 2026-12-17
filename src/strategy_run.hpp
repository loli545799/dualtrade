#pragma once
#include "dualtrade/runner.hpp"
#include "dualtrade/strategy.hpp"
namespace dt::strategy {
struct Options {
    MultiOptions lanes;
    Parameters params;
    std::string strategy,record;
    bool paper{},control{},full_depth{};
    unsigned warm_us{};
};
void replay(const std::string&,std::string_view,std::ostream&);
void run(std::span<const Symbol>,const Options&,const Keys*);
} // namespace dt::strategy
