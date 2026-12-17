#include "dualtrade/runner.hpp"
#include <barrier>
#include <random>
#include <thread>
using namespace dt;
int main() {
    constexpr Fixed limit=safety::process_cap;
    Quota<limit> pool;
    std::array<Fixed,3> cache{},used{};
    std::barrier barrier(3,[&]() noexcept {
        auto charged=pool.charged();
        if (charged<0 || charged>limit) std::abort();
        auto total=limit-charged;
        for (unsigned i=0;i<3;++i) {
            if (cache[i]<0 || used[i]<0) std::abort();
            total+=cache[i]+used[i];
        }
        if (total!=limit) std::abort();
    });
    std::vector<std::jthread> threads;
    for (unsigned i=0;i<3;++i) threads.emplace_back([&,i]{
        std::mt19937 rng(149+i);
        Credit<limit,8*unit> lane(pool);
        for (unsigned round=0;round<5000;++round) {
            for (unsigned j=0;j<32;++j) {
                auto amt=Fixed(rng()%4000+1)*unit/100;
                if (rng()%2) {
                    if (lane.take(amt)) used[i]+=amt;
                } else {
                    auto back=std::min(used[i],amt);
                    used[i]-=back;
                    lane.settle(back);
                }
                if (rng()%31==0) lane.release();
                if (pool.charged()>limit) std::abort();
            }
            cache[i]=lane.available();
            barrier.arrive_and_wait();
        }
        lane.settle(used[i]);
    });
    threads.clear();
    if (pool.charged()) return 1;
    ProcessRisk risk;
    RiskLane a(risk,true),b(risk,true);
    auto t=Clock::now();
    if (!a.admit(0,unit,t,1) || b.admit(1,unit,t+safety::interval-Clock::duration(1),1)) return 2;
    a.settle(0,unit,State::filled,1);
    a.release_credit();
    if (risk.charged()!=unit || !b.admit(1,2*unit,t+safety::interval,1)) return 3;
    b.settle(1,unit,State::canceled,1);
    b.release_credit();
    return risk.charged()!=2*unit;
}
