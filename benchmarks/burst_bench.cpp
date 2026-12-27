// One source for two versions of the core. No exchange or network dependencies.
#include "dualtrade/matching.hpp"
#include "fixtures/count_allocations.hpp"
#include <fstream>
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

void depth(bool json, unsigned n,Venue venue=Venue::okx_spot,const char* filename=nullptr) {
    Market m(venue);
    DepthBook book(m);
    std::array<std::array<Level,400>,2> sets{};
    if (filename) {
        // Distinct observed bid levels, not a claim that an 800-row
        // exchange update occurred. Alternate disjoint sets of 400.
        std::ifstream input(filename);
        std::string symbol,price,size;
        unsigned rows;
        if (!(input>>symbol>>rows) || symbol!=m.symbol || rows!=800)
            throw std::runtime_error("expected 800 captured bid levels for this symbol");
        Fixed prior=INT64_MAX-unit;
        for (auto& set:sets) for (auto& level:set) {
            std::int64_t seq,orders;
            if (!(input>>price>>size>>orders>>seq) || seq<=0 || orders<=0 || orders>UINT32_MAX)
                throw std::runtime_error("bad captured bid level");
            level={decimal(price),decimal(size),std::uint32_t(orders)};
            if (level.price>=prior || level.price<=0 || level.size<=0)
                throw std::runtime_error("expected descending positive bid levels");
            prior=level.price;
        }
        if (input>>price) throw std::runtime_error("unexpected extra level");
    } else {
        for (int i=0;i<400;++i) {
            sets[0][i]={(10000-i)*unit,unit,1};
            sets[1][i]={(10400-i)*unit,unit,1};
        }
    }
    std::array asks{Level{filename ? sets[0][0].price+unit : 20000*unit,unit,1}};
    book.apply_levels({m,true,-1,1,1,sets[0],asks,Clock::now()});
    std::array<std::vector<Level>,2> changes;
    std::array<std::string,2> wire;
    std::mt19937 gen(852);
    for (unsigned phase=0;phase<2;++phase) {
        auto& rows=changes[phase];
        for (std::size_t i=0;i<sets[0].size();++i) {
            rows.push_back(phase ? sets[0][i] : Level{sets[0][i].price,0,0});
            rows.push_back(phase ? Level{sets[1][i].price,0,0} : sets[1][i]);
        }
        std::shuffle(rows.begin(),rows.end(),gen);
        auto& body=wire[phase];
        body=R"({"arg":{"channel":"books","instId":")"+m.symbol+R"("},"action":"update","data":[{"ts":"1","prevSeqId":)"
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
            const auto& expected=sets[1-phase][j];
            if (row.price!=expected.price || row.size!=expected.size || row.orders!=expected.orders)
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
int main(int argc,char** argv) try {
    if ((argc==4 || (argc==5 && std::string_view(argv[4])=="--check")) &&
        std::string_view(argv[1])=="--levels") {
        const std::string_view name=argv[2];
        if (name!="okx-spot" && name!="okx-swap") throw std::invalid_argument("expected OKX venue");
        auto venue=name=="okx-spot" ? Venue::okx_spot : Venue::okx_swap;
        std::cout<<"CAPTURE "<<name<<" synthetic_updates=1 seed=852\n";
        const unsigned n=argc==5 ? 8 : 2000;
        depth(false,n,venue,argv[3]);
        depth(true,n,venue,argv[3]);
        return 0;
    }
    if (argc!=1 && (argc!=2 || std::string_view(argv[1])!="--check"))
        throw std::invalid_argument("expected --check or --levels MARKET FILE");
    const bool check=argc>1;
    depth(false,check?8:2000);
    depth(true,check?8:2000);
    disconnect(check?8:500);
} catch (const std::exception& error) {
    std::cerr<<error.what()<<'\n';
    return 1;
}
