// One source for two versions of the core. No exchange or network dependencies.
#include "dualtrade/matching.hpp"
#include "count_allocations.hpp"
#include <random>

namespace {
using namespace dt;
using namespace std::chrono;
struct Sample {
    std::vector<std::int64_t> times;
    std::uint64_t hash{};
    Count allocations;
    template<class F> void measure(unsigned i, F fn) {
        if (i<16) { fn(); return; }
        if (i<32) { count(allocations,fn); return; }
        const auto before=Clock::now();
        fn();
        times.push_back(duration_cast<nanoseconds>(Clock::now()-before).count());
    }
    void print(std::string_view label) {
        std::sort(times.begin(),times.end());
        std::cout<<"BURST "<<label<<" samples="<<times.size()<<" hash="<<hash
                 <<" p50_ns="<<times[(times.size()-1)/2]<<" p99_ns="<<times[(times.size()*99-1)/100]
                 <<" alloc_samples=16 calls="<<allocations.calls<<" bytes="<<allocations.bytes<<'\n';
#ifndef DT_PREVIOUS
        if (allocations.calls) throw std::runtime_error("unexpected allocation in burst workload");
#endif
    }
};

void depth(bool json, unsigned n) {
    Market m(Venue::okx_spot);
    DepthBook book(m);
    std::array<Level,400> bids;
    for (int i=0;i<400;++i) bids[i]={(10000-i)*unit,unit,1};
    std::array asks{Level{20000*unit,unit,1}};
    book.apply_levels({m,true,-1,1,1,bids,asks,Clock::now()});
    std::array<std::vector<Level>,2> changes;
    std::array<std::string,2> wire;
    std::mt19937 gen(852);
    for (unsigned phase=0;phase<2;++phase) {
        auto& rows=changes[phase];
        for (const auto& bid:bids) {
            rows.push_back({bid.price,phase?unit:0,phase});
            rows.push_back({bid.price+400*unit,phase?0:unit,1-phase});
        }
        std::shuffle(rows.begin(),rows.end(),gen);
        auto& body=wire[phase];
        body=R"({"arg":{"channel":"books","instId":"BTC-USDT"},"action":"update","data":[{"ts":"1","prevSeqId":)"
            +std::to_string(1+phase)+R"(,"seqId":)"+std::to_string(2-phase)+R"(,"bids":[)";
        for (const auto& row:rows) {
            if (body.back()!='[') body+=',';
            body+=R"([")"+format(row.price)+R"(",")"+format(row.size)+R"(","0",")"+std::to_string(row.orders)+R"("])";
        }
        body+=R"(],"asks":[]}]})";
    }
    Sample result;
    result.times.reserve(n);
    for (unsigned i=0;i<n+32;++i) {
        const int phase=i%2;
        BookUpdate update{m,false,1+phase,2-phase,1,changes[phase],{},Clock::now()};
        result.measure(i,[&]{
            if (json) book.apply(wire[phase]);
            else book.apply_levels(update);
        });
        auto levels=book.levels(Side::buy);
        if (levels.size()!=400) throw std::runtime_error("lost levels");
        for (std::size_t j=0;j<levels.size();++j) {
            const auto& row=levels[j];
            if (row.price!=bids[j].price+(phase?0:400*unit) || row.size!=unit || row.orders!=1)
                throw std::runtime_error("wrong level");
            result.hash=result.hash*31+row.price+row.size+row.orders;
        }
    }
    result.print(json?"json800":"levels800");
}

void disconnect(unsigned n) {
    Market m(Venue::okx_spot);
    DepthBook book(m);
    const std::array bids{Level{100*unit,unit,1}}, asks{Level{101*unit,unit,1}};
    std::vector<Order> orders;
    for (unsigned i=0;i<1024;++i) {
        auto num=std::to_string(i);
        orders.push_back({"dt"+std::string(24-num.size(),'0')+num,Side::buy,100*unit,unit});
    }
    Sample result;
    result.times.reserve(n);
    for (unsigned i=0;i<n+32;++i) {
        MatchingEngine engine(m,{unit,unit,unit,unit});
        engine.reserve_orders(orders.size(),orders.size());
        engine.on_book(book,book.apply_levels({m,true,-1,1,1,bids,asks,Clock::now()}));
        for (const auto& o:orders) engine.post(book,o,1);
        result.measure(i,[&]{engine.disconnect();});
        if (engine.orders().active_size()) throw std::runtime_error("residual orders");
        for (const auto& o:orders) {
            auto report=engine.orders().at(o.id).report;
            if (report.state!=State::canceled || report.filled) throw std::runtime_error("wrong terminal");
            result.hash=result.hash*31+static_cast<unsigned>(report.state);
        }
    }
    result.print("disconnect1024");
}
}
int main(int argc,char**) try {
    const bool check=argc>1;
    depth(false,check?8:2000);
    depth(true,check?8:2000);
    disconnect(check?8:500);
} catch (const std::exception& error) {
    std::cerr<<error.what()<<'\n';
    return 1;
}
