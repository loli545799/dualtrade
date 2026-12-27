#include "simulation/replay_workload.hpp"
#include <algorithm>
#include <iostream>

namespace {
using namespace dt;
void run(unsigned n) {
    Market market(Venue::okx_spot);
    DepthBook book(market);
    MatchingEngine sim(market,Rules{unit/100,unit,unit,100*unit});
    sim.reserve_orders(n,n);
    std::vector<std::string> ids;
    std::vector<std::int64_t> nanos;
    ids.reserve(n);
    nanos.reserve(n);
    sim.on_book(book,book.apply(workload::snapshot(market)));
    for (unsigned i=0; i<n; ++i) {
        auto suffix=std::to_string(i);
        ids.push_back("dt"+std::string(24-suffix.size(),'0')+suffix);
        sim.post(book,{ids.back(),Side::buy,100*unit,unit},book.timestamp());
    }
    // Repeatedly cancel near the tail of a single price level.
    for (auto it=ids.rbegin(); it!=ids.rend(); ++it) {
        const auto start=Clock::now();
        const auto report=sim.cancel(*it);
        const auto elapsed=Clock::now()-start;
        if (report.state!=State::canceled || report.filled) throw std::runtime_error("bad cancel");
        nanos.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
    }
    if (sim.orders().active_size()) throw std::runtime_error("outstanding orders");
    std::sort(nanos.begin(),nanos.end());
    std::cout<<"CANCEL fifo="<<n<<" p50_ns="<<nanos[(n-1)/2]<<" p99_ns="<<nanos[(99*n-1)/100]<<'\n';
}
}
int main() {
    for (auto n:{128u,1024u,4096u,8192u}) run(n);
}
