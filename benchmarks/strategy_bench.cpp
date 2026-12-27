#include "strategy/strategy_engine.hpp"
#include "strategy/strategy_registry.hpp"
#include "simulation/shadow_port.hpp"
#include "fixtures/fixtures.hpp"
#include "adapters/okx/books5.hpp"
#include "adapters/okx/signal_warmup.hpp"
#include "fixtures/count_allocations.hpp"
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
void depth(const std::string& path,bool five,unsigned rounds) {
    auto frames=read(path);
    Market m(Venue::okx_swap);
    DepthBook source(m),book(m);
    std::vector<std::string> messages;
    auto rows=[](std::span<const Level> input) {
        std::string text="[";
        for (auto l:input) {
            if (text.size()>1) text+=',';
            text+=R"([")"+format(l.price)+R"(",")"+format(l.size)+R"(","0",")"+std::to_string(l.orders)+R"("])";
        }
        return text+"]";
    };
    for (auto& frame:frames) {
        auto update=frame.view(m);
        auto event=source.try_levels_at(update,update.received);
        if (event==BookEvent::gap || event==BookEvent::malformed) std::abort();
        if (event==BookEvent::heartbeat) continue;
        auto top=[&](Side s){auto levels=source.levels(s);return levels.first(std::min<std::size_t>(levels.size(),5));};
        auto msg=std::string(R"({"arg":{"channel":")")+(five ? "books5":"books")+R"(","instId":"BTC-USDT-SWAP"},)";
        if (!five) msg+=std::string(R"("action":")")+(update.snapshot ? "snapshot":"update")+R"(",)";
        msg+=R"("data":[{"ts":")"+std::to_string(update.timestamp)+R"(","seqId":)"+std::to_string(update.next);
        if (!five) msg+=R"(,"prevSeqId":)"+std::to_string(update.previous);
        msg+=R"(,"bids":)"+rows(five ? top(Side::buy) : update.bids);
        msg+=R"(,"asks":)"+rows(five ? top(Side::sell) : update.asks)+"}]}";
        messages.push_back(std::move(msg));
    }
    profile::Histogram<> handler,bytes;
    std::uint64_t hash{};
    Count alloc;
    BookPacket packet{};
    count(alloc,[&]{
        for (unsigned round=0;round<rounds;++round) for (const auto& msg:messages) {
            auto t=Clock::now();
            auto code=five ? scan::five(m,msg,packet,t) : decode_book(m,msg,packet,t);
            if (code!=WireStatus::ok) std::abort();
            auto event=book.try_levels(packet.view(m));
            if (event!=BookEvent::snapshot && event!=BookEvent::change) std::abort();
            handler.add(nanos(Clock::now()-t));
            bytes.add(msg.size());
            for (auto side:{Side::buy,Side::sell}) {
                auto levels=book.levels(side);
                hash=(hash^std::uint64_t(side))*1099511628211ULL;
                for (auto l:levels.first(std::min<std::size_t>(5,levels.size()))) {
                    hash=(hash^std::uint64_t(l.price))*1099511628211ULL;
                    hash=(hash^std::uint64_t(l.size))*1099511628211ULL;
                    hash=(hash^std::uint64_t(l.orders))*1099511628211ULL;
                }
            }
        }
    });
    if (alloc.calls) std::abort();
    handler.print(std::cout,"ALL","depth-handler");
    bytes.print(std::cout,"ALL","depth-bytes");
    std::cout<<"DEPTH five="<<five<<" hash="<<hash<<" allocations="<<alloc.calls<<'\n';
}
void feature(const std::string& path,unsigned levels,unsigned rounds,unsigned mode) {
    auto frames=read(path);
    Market m(Venue::okx_swap);
    auto stats=std::make_unique<Metrics>();
    Parameters params;
    params.levels=levels;
    params.incremental=mode==1;
    Dispatcher<Imbalance> d(m,fixtures::filters(m.venue),params);
    if (mode==2) d.book.track_changes(levels);
    std::uint64_t hash=0;
    Count alloc;
    count(alloc,[&]{
        for (unsigned round=0;round<rounds;++round) for (const auto& frame:frames) {
            auto u=frame.view(m);
            auto t=Clock::now();
            auto event=d.book.try_levels_at(u,u.received);
            if (event==BookEvent::gap || event==BookEvent::malformed) std::abort();
            if (event==BookEvent::heartbeat) continue;
            d.deliver(event,t,stats.get(),u.bids.size()+u.asks.size());
            stats->contention.depth.add(nanos(Clock::now()-t));
            for (auto side:{d.strategy.bid,d.strategy.ask}) {
                hash=(hash^std::uint64_t(side))*1099511628211ULL;
                hash=(hash^std::uint64_t(side>>64))*1099511628211ULL;
            }
        }
    });
    if (alloc.calls) std::abort();
    stats->callbacks[1].print(std::cout,"ALL","on_book");
    stats->large.print(std::cout,"ALL","on_book_200");
    stats->contention.depth.print(std::cout,"ALL","apply-feature");
    std::cout<<"FEATURE mode="<<mode<<" levels="<<levels<<" frames="<<frames.size()<<" hash="<<hash<<" allocations="<<alloc.calls<<'\n';
}
void cold(unsigned sleep_ms,unsigned n,bool warm) {
    Market m(Venue::okx_spot);
    auto r=fixtures::filters(m.venue);
    r.inst_id_code=1234;
    ShadowPort port(m,r);
    auto stats=std::make_unique<Metrics>();
    RunStop stop{};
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
    SignalWarmup warmer(m,r);
    warmer.remember(fixtures::okx_frame);
    Count alloc;
    std::clock_t start=std::clock();
    auto wall=Clock::now();
    count(alloc,[&] {
        for (unsigned i=0;i<n;++i) {
            using namespace std::chrono_literals;
            if (warm && sleep_ms) {
                auto now=Clock::now(),until=now+std::chrono::milliseconds(sleep_ms);
                for (auto at=now+1ms;at<until;) {
                    std::this_thread::sleep_until(at);
                    if (Clock::now()>=until) break;
                    if (!warmer.run(engine.d.strategy)) std::abort();
                    at+=1ms;
                    if (at<Clock::now()) at=Clock::now()+1ms;
                }
                std::this_thread::sleep_until(until);
            } else if (sleep_ms) std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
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
    if (argc==4 && (std::string_view(argv[1])=="cold" || std::string_view(argv[1])=="warm"))
        cold(std::stoul(argv[2]),std::stoul(argv[3]),std::string_view(argv[1])=="warm");
    else if ((argc==5 || argc==6) && std::string_view(argv[1])=="book")
        feature(argv[2],std::stoul(argv[3]),std::stoul(argv[4]),argc==6 ? std::stoul(argv[5]) : 0);
    else if (argc==5 && std::string_view(argv[1])=="depth") depth(argv[2],std::stoul(argv[3]),std::stoul(argv[4]));
    else return 2;
}
