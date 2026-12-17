#include "strategy_engine.hpp"
#include "fixtures.hpp"
#include "count_allocations.hpp"
using namespace dt;
using namespace dt::strategy;
namespace {
struct Owned {
    Depth header;
    std::vector<Level> bids,asks;
    BookUpdate view(const Market& m) const {
        return {m,header.snapshot,header.previous,header.next,header.ts,bids,asks,header.read};
    }
};
std::vector<Owned> read(const std::string& path) {
    std::ifstream in(path,std::ios::binary);
    Record row;
    std::uint64_t seq=0;
    std::vector<Owned> frames;
    while (in.read(reinterpret_cast<char*>(&row),sizeof row)) {
        if (row.checksum!=row.hash() || row.serial!=++seq || row.symbol) std::abort();
        if (row.tag==Tag::depth) frames.push_back({row.get<Depth>(),{},{}});
        if (row.tag==Tag::bid) frames.back().bids.push_back(row.get<Level>());
        if (row.tag==Tag::ask) frames.back().asks.push_back(row.get<Level>());
        if (row.tag==Tag::end && !frames.empty()) return frames;
    }
    throw ApiError("expected one complete BTC swap recording");
}
void feature(const std::string& path,unsigned levels,unsigned rounds) {
    auto frames=read(path);
    Market m(Venue::okx_swap);
    auto stats=std::make_unique<Metrics>();
    Parameters params;
    params.levels=levels;
    Dispatcher<Imbalance> d(m,fixtures::filters(m.venue),params);
    std::uint64_t hash=0;
    Count alloc;
    count(alloc,[&]{
        for (unsigned round=0;round<rounds;++round) for (const auto& frame:frames) {
            auto u=frame.view(m);
            auto t=Clock::now();
            auto event=d.book.try_levels(u);
            if (event==BookEvent::gap || event==BookEvent::malformed) std::abort();
            if (event==BookEvent::heartbeat) continue;
            d.deliver(event,t,stats.get(),u.bids.size()+u.asks.size());
            stats->contention.depth.add(nanos(Clock::now()-t));
            hash=(hash^std::uint64_t(d.strategy.bid-d.strategy.ask))*1099511628211ULL;
        }
    });
    if (alloc.calls) std::abort();
    stats->callbacks[1].print(std::cout,"ALL","on_book");
    stats->large.print(std::cout,"ALL","on_book_200");
    stats->contention.depth.print(std::cout,"ALL","apply-feature");
    std::cout<<"FEATURE levels="<<levels<<" frames="<<frames.size()<<" hash="<<hash<<" allocations="<<alloc.calls<<'\n';
}
void cold(unsigned sleep_ms,unsigned n) {
    Market m(Venue::okx_spot);
    auto r=fixtures::filters(m.venue);
    r.inst_id_code=1234;
    ShadowPort port(m,r);
    auto stats=std::make_unique<Metrics>();
    std::atomic<bool> stop{};
    Engine<Imbalance,ShadowPort> engine(m,r,{},port,*stats,stop);
    auto t=Clock::now();
    Level bid{46813*unit,3*unit,1},ask{46814*unit,unit,1};
    engine.now=t;
    engine.callback(engine.d.book.apply_levels({m,true,-1,1,1,{&bid,1},{&ask,1},t}));
    engine.callback(Trade{1,1,Side::buy,ask.price,1,m.key()});
    auto measure=[&] {
        Quote q;
        auto read=Clock::now();
        if (try_quote(m,fixtures::okx_frame,q)!=WireStatus::ok) std::abort();
        engine.quote(q,q.received,read,t);
    };
    for (unsigned i=0;i<1024;++i) measure();
    engine.observing=true;
    Count alloc;
    std::clock_t start=std::clock();
    auto wall=Clock::now();
    count(alloc,[&] {
        for (unsigned i=0;i<n;++i) {
            if (sleep_ms) std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
            measure();
        }
    });
    if (alloc.calls || stats->orders!=n) std::abort();
    auto seconds=std::chrono::duration<double>(Clock::now()-wall).count();
    auto used=100.*(std::clock()-start)/CLOCKS_PER_SEC/seconds;
    stats->latency.print(std::cout,std::to_string(sleep_ms),"t0-t2");
    std::cout<<"COLD ms="<<sleep_ms<<" cpu_pct="<<used<<" allocations="<<alloc.calls<<'\n';
}
}
int main(int argc,char** argv) {
    if (argc==4 && std::string_view(argv[1])=="cold") cold(std::stoul(argv[2]),std::stoul(argv[3]));
    else if (argc==5 && std::string_view(argv[1])=="book") feature(argv[2],std::stoul(argv[3]),std::stoul(argv[4]));
    else return 2;
}
