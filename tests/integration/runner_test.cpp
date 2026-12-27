#include "dualtrade/runner.hpp"
#include "fixtures/ws_fixture.hpp"
#include "runtime/affinity.hpp"
#include "adapters/okx/shadow.hpp"
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <barrier>
#include <random>
#include <iostream>

namespace {
using namespace dt;
using namespace std::chrono_literals;
namespace json=boost::json;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("runner assertion at "+std::to_string(__LINE__)+": " #x); } while(false)

struct Exchange : Transport {
    Market m;
    ws_fixture::Mock base;
    unsigned queries{};
    bool fail{};
    std::string result="live";
    Fixed filled{};
    explicit Exchange(Market value):m(std::move(value)){}
    Reply send(const Request& r) override {
        CHECK(r.method=="GET");
        if (r.path==m.rules_path()) {
            auto root=json::parse(base.send(Request(base.m.rules_path())).body);
            auto& row=root.at("data").at(0).as_object();
            row["instId"]=m.symbol;
            row["baseCcy"]=m.base;
            return {200,json::serialize(root)};
        }
        if (r.path.starts_with("/api/v5/trade/orders-pending")) return {200,R"({"code":"0","data":[]})"};
        if (r.path.starts_with("/api/v5/trade/order?")) {
            ++queries;
            CHECK(r.path.ends_with(fixtures::id));
            if (fail) return {200,R"({"code":"51603","data":[]})"};
            return {200,json::serialize(json::object{{"code","0"},{"data",json::array{
                json::object{{"instId",m.symbol},{"clOrdId",fixtures::id},{"state",result},{"accFillSz",format(filled)}}}}})};
        }
        return base.send(r);
    }
    Quote tick() {
        auto root=json::parse(fixtures::okx_frame);
        root.at("arg").as_object()["instId"]=m.symbol;
        root.at("data").at(0).as_object()["ts"]=std::to_string(now_ms());
        Quote q;
        CHECK(try_quote(m,json::serialize(root),q)==WireStatus::ok);
        return q;
    }
    std::string push(const Order& o,std::string state,Fixed qty,int ts) {
        return json::serialize(json::object{
            {"arg",json::object{{"channel","orders"},{"instId",m.symbol},{"instType","SPOT"}}},
            {"data",json::array{json::object{{"instId",m.symbol},{"clOrdId",fixtures::id},{"side","buy"},
                {"px",format(o.price)},{"sz",format(o.size)},{"state",state},{"accFillSz",format(qty)},{"uTime",ts}}}}});
    }
};

// Two independent feeds per symbol. Alternate the first source and force
// only one lane through the DOM fallback to exercise thread-local state.
void shadow_lanes() {
    using S=profile::ShadowStats;
    std::vector<Symbol> symbols;
    for (auto name:{"BTC","ETH","SOL","XRP","DOGE","ADA","LINK","LTC"})
        symbols.push_back({Market(Venue::okx_swap,name).public_feed()});
    MultiOptions options;
    options.workers=options.sources=2;
    options.shadow=true;
    std::vector<S> stats(symbols.size());
    auto risk=run_workers(symbols,options,[&](unsigned lane,auto ids,RiskLane&){
        auto rules=fixtures::filters(Venue::okx_swap);
        rules.inst_id_code=7;
        std::vector<std::unique_ptr<profile::ShadowPath>> paths;
        for (auto id:ids)
            paths.emplace_back(std::make_unique<profile::ShadowPath>(symbols[id].market,rules,2,stats[id]));
        for (unsigned seq=1;seq<=32;++seq) {
            for (unsigned i=0;i<ids.size();++i) {
                auto& market=symbols[ids[i]].market;
                auto& shadow=*paths[i];
                auto quote=json::parse(fixtures::swap_frame);
                quote.at("arg").as_object()["instId"]=market.symbol;
                quote.at("data").at(0).as_object()["seqId"]=seq;
                if (lane) quote.as_object()["extension"]=7;
                auto frame=json::serialize(quote);
                auto depth=quote;
                auto& row=depth.at("data").at(0).as_object();
                row["prevSeqId"]=seq==1 ? -1 : int(seq-1);
                depth.as_object()["action"]=seq==1 ? "snapshot" : "update";
                depth.at("arg").as_object()["channel"]="books";
                auto book=json::serialize(depth);
                for (auto source:{seq%2,1-seq%2}) {
                    auto t=Clock::now();
                    CHECK(shadow.quote(source,frame,t,t-1ms,true)==WireStatus::ok);
                    CHECK(shadow.depth(source,book,Clock::now(),{},Clock::time_point::max())==WireStatus::ok);
                }
            }
        }
        for (unsigned i=0;i<ids.size();++i) {
            auto& s=stats[ids[i]];
            CHECK(s.bbo_rx==64 && s.book_rx==64 && s.gaps==0);
            CHECK(s.dist[S::idle2].count()==32 && s.dist[S::depth_total].count()==32);
#ifndef DT_DOM_ONLY
            CHECK(s.bbo_fallbacks==64*lane && s.book_fallbacks==64*lane);
#endif
            CHECK(paths[i]->bbo.stats.wins[0]==16 && paths[i]->bbo.stats.wins[1]==16);
        }
    });
    CHECK(!risk.reservations && !risk.closed && !risk.charged);
    auto all=std::make_unique<S>();
    for (auto& s:stats) all->merge(s);
    CHECK(all->dist[S::total].count()==256 && all->dist[S::encoded].count()==256);
    CHECK(all->dist[S::rows].count()==256 && all->dist[S::rows].maximum()==2);
    CHECK(all->bbo_wall.count()==256 && all->book_wall.count()==256);
}

void fault(unsigned mode) {
    Exchange api(Market{Venue::okx_spot});
    Gateway g({api.m,api},fixtures::keys);
    g.prepare();
    ProcessRisk risk;
    RiskLane lane(risk);
    DemoCycle cycle(g,lane,0,ClientId(fixtures::id));
    unsigned orders=0,cancels=0;
    auto writes=[&](std::string msg){
        auto op=json::parse(msg).at("op").as_string();
        if (op=="order") ++orders;
        else {CHECK(op=="cancel-order"); ++cancels;}
    };
    auto connect=[&]{
        auto ws=std::make_unique<WsOrders>(g,writes);
        ws->receive(ws_fixture::subscribe(api.m),{});
        return ws;
    };
    auto read=[&] {
        auto batch=cycle.gate.subscribed();
        batch.read(api.m,fixtures::keys,0,api);
        return batch;
    };
    auto ws=connect();
    CHECK(!cycle.gate.ready() && !cycle.quote(*ws,api.tick()));
    CHECK(cycle.gate.complete(read()) && cycle.quote(*ws,api.tick()));
    const auto o=g.orders().at(fixtures::id).order;
    auto push=[&](std::string state,int ts) {
        ws->receive(api.push(o,state,0,ts),{});
        cycle.reconcile(*ws);
    };
    CHECK(orders==1 && ws->outstanding()==1);
    if (mode==1 || mode==4 || mode==5) {
        push("live",1);
        CHECK(cancels==1);
        if (mode==1) api.result="canceled";
        if (mode==5) {api.result="partially_filled";api.filled=1;}
    }
    cycle.gate.disconnect();
    ws.reset();
    CHECK(g.recovery_required() && !cycle.gate.ready());
    ws=connect();
    auto stale=read();
    cycle.gate.disconnect();
    ws=connect();
    if (mode==3) api.fail=true;
    auto fresh=read();
    CHECK(!cycle.gate.complete(stale) && !cycle.gate.ready());
    if (mode==2) push("canceled",4); // terminal WS beats an older REST live
    if (mode==3) {
        bool rejected=false;
        try {cycle.gate.complete(fresh);} catch (const std::exception&){rejected=true;}
        CHECK(rejected && g.recovery_required() && !cycle.gate.ready() && !cancels && risk.charged()>0);
        api.fail=false;
        fresh=read();
    }
    CHECK(cycle.gate.complete(fresh) && cycle.gate.ready());
    cycle.reconcile(*ws);
    CHECK(!cycle.quote(*ws,api.tick()));
    if (mode==4 || mode==5) {
        CHECK(cancels==2 && ws->outstanding()==1);
        // A second GET in the same socket generation cannot authorize another cancel.
        CHECK(cycle.gate.complete(read()));
        cycle.reconcile(*ws);
        CHECK(cancels==2);
        ws->receive(ws_fixture::single_reply(fixtures::id),{});
        cycle.reconcile(*ws);
        CHECK(!cycle.closed() && cancels==2 && risk.charged()>0);
        ws->receive(api.push(o,"canceled",api.filled,5),{});
        cycle.reconcile(*ws);
        CHECK(cycle.closed() && orders==1 && cancels==2);
        CHECK(risk.charged()==gross(o.price,api.filled,unit));
        CHECK(g.orders().at(o.id).report.state==State::canceled);
        return;
    }
    push("canceled",5);
    push("live",2);
    CHECK(orders==1 && cancels==(mode==2 ? 0u : 1u) && api.queries>=2);
    CHECK(cycle.closed() && !risk.charged() && g.orders().at(fixtures::id).report.state==State::canceled);
}

void affinity_test() {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(0,&mask);
    CHECK(profile::select_cpus(mask,1)==std::vector<int>{0});
    CPU_SET(2,&mask);
    CPU_SET(6,&mask);
    auto automatic=profile::select_cpus(mask,2);
    CHECK((automatic==std::vector<int>{2,6}));
    auto spare=profile::helper_mask(mask,automatic);
    CHECK(CPU_COUNT(&spare)==1 && CPU_ISSET(0,&spare));
    auto all=profile::select_cpus(mask,3);
    CHECK(all.back()==0 && CPU_COUNT(&mask)==3);
    auto shared=profile::helper_mask(mask,all);
    CHECK(CPU_EQUAL(&mask,&shared));
    std::vector<int> explicit_ids{6,0};
    CHECK(profile::select_cpus(mask,2,explicit_ids)==explicit_ids);
    for (auto ids:{std::array{6,6},std::array{1,2},std::array{0,-1}}) {
        try {profile::select_cpus(mask,2,ids);CHECK(false);}
        catch(const std::invalid_argument&){}
    }
}

void budget() {
    {
        ProcessRisk shared;
        RiskLane lane(shared);
        auto now=Clock::time_point{}+1s;
        for (unsigned i=1;i<=8;++i) CHECK(lane.admit(2,2*unit,now+i*1s,i));
        CHECK(!lane.admit(2,unit,now+10s,9));
        for (unsigned i=8;i>1;--i) lane.settle(2,unit,State::canceled,i);
        CHECK(shared.charged()==9*unit);
        RiskReport report;
        while (lane.consume(report)) {}
        CHECK(lane.flush() && !lane.admit(2,unit,now+12s,1));
        lane.settle(2,0,State::rejected,1);
        CHECK(shared.charged()==7*unit);
    }
    CHECK(gross(1,1,1)==1 && gross(100*unit,2*unit,unit/100)==2*unit);
    ProcessRisk risk;
    RiskLane a(risk),b(risk);
    auto t=Clock::time_point{}+1s;
    CHECK(a.admit(0,200*unit,t));
    CHECK(!b.admit(1,unit,t+199ms));
    CHECK(!b.admit(1,51*unit,t+200ms));
    CHECK(b.admit(1,50*unit,t+200ms));
    CHECK(risk.charged()==demo_cap);
    a.settle(0,unit,State::canceled);
    b.settle(1,50*unit,State::filled);
    CHECK(risk.charged()==51*unit);
    ProcessRisk p;
    RiskLane lane(p);
    for (unsigned i=0;i<8;++i) CHECK(lane.admit(i,unit,t+1s*i));
    CHECK(!lane.admit(8,unit,t+9s));
    for (unsigned i=0;i<8;++i) lane.settle(i,0,State::canceled);
    RiskReport r;
    CHECK(lane.consume(r) && r.symbol==0 && !lane.admit(8,unit,t+10s));
    for (unsigned i=1;i<16;++i) {
        lane.flush();
        CHECK(lane.consume(r) && r.symbol==i%8 && r.delta==(i<8 ? unit : -unit));
    }
    CHECK(!lane.consume(r) && !p.charged() && lane.admit(8,unit,t+11s));
}

struct Trace {
    std::vector<State> states;
    Fixed filled{};
    unsigned attempts{};
    bool operator==(const Trace&) const=default;
};

struct ReplaySymbol {
    Exchange api;
    Gateway gateway;
    Rules rules;
    Trace& trace;
    WsHooks hooks;
    WsOrders router;
    Quote tick;
    Order order;
    unsigned next{};
    ReplaySymbol(const Market& m,Trace& events)
        :api(m),gateway({api.m,api},fixtures::keys),rules(gateway.prepare()),trace(events),
         router(gateway,[this](std::string){trace.states.push_back(State::unknown);}) {
        hooks.order=[this](WsOrders&,const ManagedOrder& entry){
            trace.states.push_back(entry.report.state);
            trace.filled=entry.report.filled;
        };
    }
    void event(unsigned step) {
        CHECK(step==next++);
        switch (step) {
        case 0: router.receive(ws_fixture::subscribe(api.m),hooks); break;
        case 1: tick=api.tick(); break;
        case 2:
            order=sample_order(api.m,rules,tick,ClientId(fixtures::id));
            router.place(order,tick);
            break;
        case 3: router.receive(api.push(order,"live",0,1),hooks); break;
        case 4: router.receive(api.push(order,"partially_filled",1,2),hooks); break;
        case 5: router.receive(api.push(order,"live",0,1),hooks); break;
        case 6: router.receive(api.push(order,"filled",order.size,3),hooks); break;
        case 7: router.receive(api.push(order,"canceled",1,4),hooks); break;
        default: CHECK(false);
        }
    }
};

auto replay(unsigned n,unsigned seed) {
    // Each round has a single virtual admission time shared by all workers.
    // Which symbol wins is intentionally unspecified. The time, amount and
    // total count are deterministic. Six successful reports fit even if the
    // consumer is descheduled throughout the test.
    struct Round {std::chrono::milliseconds elapsed;Fixed amount;unsigned successes;};
    static constexpr Round rounds[]{
        {0ms,100*unit,1}, {199ms,100*unit,0}, {200ms,100*unit,1}, {399ms,50*unit,0},
        {400ms,51*unit,0}, {401ms,50*unit,1}, {601ms,1,0}, {1000ms,unit,0}
    };
    std::vector<Symbol> symbols;
    for (unsigned i=0;i<12;++i) symbols.push_back({Market(Venue::okx_spot,"SYM"+std::to_string(i)),1+i%3});
    std::array<Trace,12> result;
    std::array<std::atomic<unsigned>,std::size(rounds)> wins{};
    std::barrier clock_step(n);
    std::array<unsigned,4> switches{},owned{};
    auto summary=run_workers(symbols,{n},[&](unsigned lane,auto ids,RiskLane& risk){
        struct Leave {
            std::barrier<>& barrier;
            ~Leave() {barrier.arrive_and_drop();}
        } leave{clock_step};
        boost::asio::io_context ctx(1);
        owned[lane]=ids.size();
        std::array<std::unique_ptr<ReplaySymbol>,12> sessions;
        for (auto id:ids) sessions[id]=std::make_unique<ReplaySymbol>(symbols[id].market,result[id]);
        std::mt19937 rng(seed+lane);
        std::vector<unsigned> sequence;
        for (auto id:ids) sequence.insert(sequence.end(),std::size(rounds),id);
        std::shuffle(sequence.begin(),sequence.end(),rng);
        std::array<unsigned,12> cursor{};
        std::vector<unsigned> contenders(ids.begin(),ids.end());
        unsigned last=12;
        for (unsigned r=0;r<std::size(rounds);++r) {
            for (unsigned k=0;k<ids.size();++k) {
                const auto id=sequence[r*ids.size()+k];
                boost::asio::post(ctx,[&,id,step=cursor[id]++]{
                    if (id!=last) ++switches[lane];
                    last=id;
                    sessions[id]->event(step);
                });
            }
            std::shuffle(contenders.begin(),contenders.end(),rng);
            for (auto id:contenders) boost::asio::post(ctx,[&,id,r]{
                ++result[id].attempts;
                auto when=Clock::time_point{}+1s+rounds[r].elapsed;
                if (risk.admit(id,rounds[r].amount,when)) {
                    ++wins[r];
                    risk.settle(id,rounds[r].amount,State::filled);
                }
            });
            boost::asio::post(ctx,[&]{clock_step.arrive_and_wait();});
        }
        ctx.run();
        for (auto id:ids) {
            auto& s=*sessions[id];
            CHECK(s.next==std::size(rounds) && s.trace.attempts==std::size(rounds));
            CHECK((s.trace.states==std::vector<State>{State::unknown,State::live,State::partial,State::filled}));
            CHECK(s.gateway.orders().at(s.order.id).report.state==State::filled && s.trace.filled==s.order.size);
        }
    });
    for (unsigned i=0;i<n;++i) CHECK(owned[i] && switches[i]>owned[i]);
    for (unsigned r=0;r<std::size(rounds);++r) CHECK(wins[r]==rounds[r].successes);
    CHECK(summary.reservations==3 && summary.closed==3 && summary.charged==demo_cap);
    return result;
}
}
int main(){
    affinity_test();
    shadow_lanes();
    budget();
    for (unsigned i=0;i<6;++i) fault(i);
    constexpr unsigned seed=0x4171;
    auto expected=replay(1,seed);
    for (unsigned i=0;i<10;++i) CHECK(replay(3,seed+i)==expected);
    std::cout<<"PASS 12 symbols interleaved, 1 vs 3 workers, 6 recovery cases, "
             <<"96 risk attempts/run, 3 admitted, 250 USDT, backpressure\n";
}
