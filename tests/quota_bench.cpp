#include "dualtrade/quota.hpp"
#include "affinity.hpp"
#include "histogram.hpp"
#include <barrier>
#include <iostream>
#include <random>
#include <thread>

using namespace dt;
namespace {
constexpr Fixed cap=1000000*unit;
struct alignas(64) Result {
    profile::Histogram<> latency;
    Clock::time_point start,end;
};
template<bool Split> void measure(unsigned n,unsigned count) {
    auto cpus=profile::allowed_cpus(n);
    std::vector<Result> results(n);
    Quota<cap> pool;
    std::barrier start(n);
    std::vector<std::jthread> workers;
    for (unsigned i=0;i<n;++i) workers.emplace_back([&,i]{
        profile::pin(cpus[i]);
        Credit<cap,8*unit> local(pool);
        auto& lane=[&]() -> auto& {
            if constexpr (Split) return local;
            else return pool;
        }();
        auto& own=results[i];
        start.arrive_and_wait();
        own.start=Clock::now();
        for (unsigned j=0;j<count;++j) {
            auto amount=Fixed(j%7+1)*unit;
            auto begin=Clock::now();
            if (!lane.take(amount)) std::abort();
            auto end=Clock::now();
            lane.settle(amount);
            own.latency.add((end-begin).count());
        }
        own.end=Clock::now();
    });
    workers.clear();
    if (pool.charged()) std::abort();
    auto from=results[0].start,to=results[0].end;
    profile::Histogram<> all;
    for (auto& r:results) {
        all.merge(r.latency);
        from=std::min(from,r.start);
        to=std::max(to,r.end);
    }
    all.print(std::cout,std::to_string(n),"admit");
    std::cout<<"OPS threads="<<n<<" pairs_per_s="<<n*count/std::chrono::duration<double>(to-from).count()<<'\n';
}
}
int main(int argc,char** argv) {
    auto n=argc==1 ? 3u : unsigned(std::stoul(argv[1]));
    for (unsigned i=1;i<=n;++i) {
        if (argc>2 && std::string_view(argv[2])=="split") measure<true>(i,300000);
        else measure<false>(i,300000);
    }
}
