#include "dualtrade/ws_orders.hpp"
#include "strategy/strategy_registry.hpp"
#include "simulation/shadow_port.hpp"
#include "fixtures/ws_fixture.hpp"
#include "strategy/strategy_engine.hpp"
#include "fixtures/count_allocations.hpp"
#include <charconv>
#include <sstream>
#include <thread>
using namespace dt;

static void queue_test(){
    ws_fixture::Mock api;
    Gateway g({api.m,api},fixtures::keys);
    auto rules=g.prepare();
    WsWriteQueue writes(3);
    WsOrders ws(g,writes,[](bool){});
    ws.receive(ws_fixture::subscribe(api.m),{});
    auto q=fixtures::quote(api.m.venue);
    q.exchange_ms=now_ms();
    LatencyLog log(1);
    WsHooks hooks;
    hooks.quote=[&](WsOrders& router,const Quote& quote) {
        router.place(sample_order(api.m,rules,quote,ClientId(fixtures::id)),quote);
    };
    writes.push([](WsFrame& msg){msg="ping";});
    ws.on_quote(hooks,q,q.received,log);
    ws.cancel(fixtures::id);
    for (int i=0;i<3;++i) {
        writes.initiated();
        writes.complete(Clock::now());
        if (log.count()!=unsigned(i>=1)) throw std::runtime_error("unrelated write timed");
    }
    std::ostringstream os;
    log.print(os,"fixture");
    for (auto segment:{"t2-t2b","t2b-t2c","t2c-t3","t0-t3"})
        if (os.str().find(std::string("segment=")+segment+" n=1 ")==std::string::npos) std::abort();
}

int main(int argc,char** argv) {
    unsigned cold_ms=0;
    bool framework=argc==2 && std::string_view(argv[1])=="--strategy";
    if (framework) argc=1;
    if (argc!=1) {
        if (argc!=3 || std::string_view(argv[1])!="--cold-ms") return 2;
        std::string_view arg=argv[2];
        auto end=arg.data()+arg.size();
        auto [p,ec]=std::from_chars(arg.data(),end,cold_ms);
        if (ec!=std::errc{} || p!=end || cold_ms>60000) return 2;
    }
    queue_test();
    const unsigned repetitions=argc==1 ? 100000 : 200;
    Market m(Venue::okx_spot);
    auto rules=fixtures::filters(m.venue);
    ClientId id(fixtures::id);
    LatencyLog log(repetitions);
    std::uint64_t hash=1469598103934665603ULL;
    auto digest=[&](const auto& order) {
        for (auto field:{std::uint64_t(order.price),std::uint64_t(order.side),std::uint64_t(order.size)})
            hash=(hash^field)*1099511628211ULL;
    };
    rules.inst_id_code=1234;
    RunStop stop{};
    auto metrics=std::make_unique<strategy::Metrics>();
    strategy::ShadowPort port(m,rules);
    strategy::Engine<strategy::Sample,strategy::ShadowPort> engine(m,rules,{},port,*metrics,stop);
    engine.observing=true;
    auto measure=[&] {
        Quote q;
        auto start=Clock::now();
        if (try_quote(m,fixtures::okx_frame,q)!=WireStatus::ok) std::abort();
        if (framework) {
            engine.quote(q,q.received,start,start);
            auto out=engine.d.intents.values();
            if (out.size()!=1 || engine.failed || metrics->rejected) std::abort();
            log.add({start,q.received,engine.decision,{}});
            digest(out.front().child);
        } else {
            auto order=sample_order(m,rules,q,id);
            auto decision=Clock::now();
            log.add({start,q.received,decision,{}});
            digest(order);
        }
    };
    for (int i=0;i<1024;++i) measure();
    log=LatencyLog(repetitions);
    Count allocations;
    count(allocations,[&]{
        for (unsigned i=0;i<repetitions;++i) {
            if (cold_ms) std::this_thread::sleep_for(std::chrono::milliseconds(cold_ms));
            measure(); // t0 excludes the sleep and wake-up latency.
        }
    });
    if (allocations.calls || !hash || log.count()!=repetitions) std::abort();
    if (argc!=1) std::cout<<"COLD sleep_ms="<<cold_ms<<" warmup=1024 samples="<<repetitions<<'\n';
    log.print(std::cout,m.symbol);
    std::cout<<"OFFLINE allocations="<<allocations.calls<<" hash="<<hash<<'\n';
}
