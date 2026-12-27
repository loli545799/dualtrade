#pragma once
#include <dualtrade/runtime/workers.hpp>
#include "dualtrade/orders.hpp"
#include "dualtrade/strategy.hpp"
namespace dt::strategy {
enum class ExecutionMode { shadow, paper, demo };
struct Options {
    MultiOptions lanes;
    Parameters params;
    std::string strategy,record;
    bool paper{},control{},full_depth{};
    unsigned warm_us{};
};
void replay(const std::string&,std::string_view,std::ostream&);
using SessionRunner=void (*)(std::span<const Symbol>,const Options&,ExecutionMode,const Keys*);
void run(std::span<const Symbol>,const Options&,const Keys*);
} // namespace dt::strategy
