#include "simulation/replay_workload.hpp"
#include "fixtures/count_allocations.hpp"

namespace {
using namespace dt;
using namespace dt::workload;
std::uint64_t check(bool reserve) {
    constexpr unsigned events=36000;
    Count setup, hot;
    std::vector<std::unique_ptr<Instrument>> pool;
    count(setup,[&] {
        for (unsigned i=0; i<symbols; ++i) {
            auto instrument=std::make_unique<Instrument>(i);
            if (reserve) instrument->engine.reserve_orders((events+warmup)/symbols,1);
            pool.push_back(std::move(instrument));
        }
    });
    for (unsigned i=0; i<events+warmup; ++i) {
        auto& instrument=*pool[i%symbols];
        auto input=generate(instrument.market,i);
        count(i<warmup ? setup : hot,[&]{ instrument.process(input,i); });
    }
    std::uint64_t hash{};
    for (const auto& instrument:pool) hash=31*hash+instrument->hash;
    std::cout<<"ALLOC reserve="<<reserve<<" events="<<events<<" setup_calls="<<setup.calls
             <<" setup_bytes="<<setup.bytes<<" hot_calls="<<hot.calls<<" hot_bytes="<<hot.bytes
             <<" hash="<<hash<<'\n';
    if (!reserve && !hot.calls) throw std::runtime_error("allocation counter positive control failed");
#ifndef DT_MEASURE_OLD_CORE
    if (reserve && hot.calls) throw std::runtime_error("allocation regression on replay workload");
#endif
    return hash;
}
} // namespace

int main() try {
    const auto reference=check(false);
    if (check(true)!=reference) throw std::runtime_error("preallocation changed matching results");
} catch (const std::exception& e) {
    std::cerr<<e.what()<<'\n';
    return 1;
}
