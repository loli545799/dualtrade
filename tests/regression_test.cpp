#include "strategy_engine.hpp"
#include "paper_port.hpp"
#include "dualtrade/runner.hpp"
#include "ws_fixture.hpp"
#include <thread>
#include <iostream>

namespace dt {
struct RiskProbe {
    static Block place(WsOrders& ws,const Order& o,const Quote& q,Clock::time_point t) {
        return ws.stage_at(Action::place,o,q,t);
    }
};
}

namespace {
using namespace dt;
using namespace dt::strategy;
using namespace std::chrono_literals;
#define CHECK(x) do {if (!(x)) throw std::runtime_error(#x);} while(false)

struct Watch {
    static constexpr std::string_view name="watch";
    explicit Watch(Parameters) {}
    std::array<ExecEvent,32> exec{};
    unsigned n{};
    void on_exec(Context&,const ExecEvent& e) noexcept {if (n<exec.size()) exec[n++]=e;}
};

// Real staging queue, OMS and process risk. No connections or private data.
struct Routed {
    static constexpr bool shadow=false,paper=false;
    ws_fixture::Mock api;
    Gateway gateway{{api.m,api},fixtures::keys};
    Rules rules=gateway.prepare();
    ProcessRisk risk;
    RiskLane lane{risk};
    Tokens places,cancels;
    WsWriteQueue writes;
    WsOrders ws{gateway,writes,[](bool){}};
    Time admitted{};
    unsigned generation() const {return 1;}
    bool connected() const {return true;}
    Routed() {
        gateway.orders().reserve(32,8);
        ws.schedule(places,cancels);
        ws.receive(ws_fixture::subscribe(api.m),{});
    }
    ClientId key(unsigned n) {
        ClientId id(placeholder);
        id.back()=char('0'+n);
        return id;
    }
    const ManagedOrder* find(std::string_view id) {return gateway.orders().find(id);}
    Block place(const Order& order,const Quote& q) {
        unsigned id=order.id.back()-'0'+1;
        if (!lane.admit(0,gross(order.price,order.size,rules.contract),admitted,id)) return Block::risk;
        auto result=RiskProbe::place(ws,order,q,admitted);
        if (result!=Block::none) lane.settle(0,0,State::rejected,id);
        return result;
    }
    Block cancel(const Order& order) {return ws.stage(Action::cancel,order,{}) ? Block::none : Block::risk;}
    void settle(const Order& order,const Report& report) {
        lane.settle(0,0,report.state,order.id.back()-'0'+1);
    }
};

template<class P> struct Scenario {
    std::unique_ptr<Metrics> metrics=std::make_unique<Metrics>();
    std::atomic<bool> kill{};
    Engine<Watch,P> e;
    Quote q;
    Time t=Clock::now();
    Scenario(const Market& m,Rules r,P& port) :e(m,r,{},port,*metrics,kill),
        q{100*unit,101*unit,unit,unit,1,Clock::now(),now_ms(),m.key()} {
        q.received=t;
        e.quote(q,t,t,t);
    }
    Parent& start(Fixed qty=unit) {
        ParentRequest req{1,Algorithm::twap,Side::buy,qty,q.bid,0,t,t+10s,1,1,false};
        auto* p=e.parents.submit(req,q,e.d.rules,t);
        CHECK(p);
        e.tick(t);
        return *p;
    }
};

void staging(std::string_view test) {
    Routed port;
    Scenario s(port.api.m,port.rules,port);
    auto& e=s.e;
    auto& q=s.q;
    port.admitted=s.t;
    if (test=="admission") {
        // Simulate a deschedule between risk admission and OMS registration.
        auto first=materialize({Side::buy,q.bid,unit,OrderType::post_only},port.key(7));
        std::this_thread::sleep_for(210ms);
        CHECK(port.place(first,q)==Block::none);
        CHECK(!port.lane.admit(1,unit,s.t+200ms-1ns,10));
        auto early=first;
        early.id=port.key(6);
        CHECK(RiskProbe::place(port.ws,early,q,s.t+200ms-1ns)==Block::risk);
        CHECK(RiskProbe::place(port.ws,first,q,s.t+200ms)==Block::invalid);
        s.t+=200ms;
        port.admitted=s.t;
        auto& p=s.start();
        CHECK(p.phase==Phase::working && p.child && port.ws.waiting()==2);
    } else if (test=="exchange_time") {
        e.d.quote.exchange_ms=now_ms()-3000;
        auto& p=s.start();
        CHECK(p.phase==Phase::working && !p.child && !port.risk.charged());
        CHECK(e.d.strategy.exec[0].code==std::int64_t(Block::stale));
        e.d.quote.exchange_ms=now_ms();
        port.admitted=s.t+200ms;
        e.tick(port.admitted);
        CHECK(p.child && p.phase==Phase::working);
    } else {
        auto& p=s.start();
        CHECK(port.ws.waiting()==1);
        std::this_thread::sleep_for(1550ms);
        port.ws.pump();
        port.admitted=Clock::now();
        e.tick(port.admitted);
        CHECK(p.phase==Phase::working && !p.child && !port.risk.charged());
        const auto& ev=e.d.strategy.exec[0];
        CHECK(ev.kind==ExecKind::reject && ev.local && ev.code==std::int64_t(Block::stale));
        port.admitted+=200ms;
        e.d.quote.exchange_ms=now_ms();
        e.tick(port.admitted);
        CHECK(p.child==2 && p.phase==Phase::working);
    }
}

void matching(std::string_view test) {
    auto m=Market(Venue::okx_spot).public_feed();
    Rules r{unit,unit,unit,2*unit};
    PaperPort port(m,r);
    Scenario s(m,r,port);
    auto& e=s.e;
    auto& book=e.d.book;
    Level bid{99*unit,unit,1},ask{test=="cross" ? 100*unit : 101*unit,unit,1};
    if (test!="unsynced") {
        auto event=book.apply_levels({m,true,-1,1,1000,{&bid,1},{&ask,1},s.t-3s});
        port.on_book(book,event);
        CHECK(book.apply_levels({m,false,1,1,1001,{},{},s.t})==BookEvent::heartbeat);
    }
    if (test=="permanent") e.d.rules.max_qty=unit/2;
    auto& p=s.start();
    if (test=="permanent") {
        CHECK(p.phase==Phase::done && p.reason==Reason::failed);
        return;
    }
    CHECK(p.phase==Phase::working);
    auto& strategy=e.d.strategy;
    if (test=="cross") {
        CHECK(strategy.n==2 && strategy.exec[0].state==State::accepted);
        CHECK(strategy.exec[1].state==State::canceled && !p.filled && !p.working);
    } else if (test=="unsynced") {
        CHECK(!p.child && strategy.exec[0].code==std::int64_t(Block::recovering));
    } else CHECK(book.top().received==s.t && p.child);
}
struct Alarm {
    static constexpr std::string_view name="alarm";
    bool cancel{},rearm{};
    unsigned fired{};
    explicit Alarm(Parameters) {}
    void on_exec(Context& c,const ExecEvent&) noexcept {
        c.set_timer(cancel ? Time::max() : c.now()+500ms);
    }
    void on_timer(Context& c) noexcept {
        ++fired;
        if (rearm && fired==1) c.set_timer(c.now()+500ms);
    }
};
void timer(std::string_view test) {
    Market m(Venue::okx_spot);
    auto r=fixtures::filters(m.venue);
    r.inst_id_code=7;
    ShadowPort port(m,r);
    std::atomic<bool> stop{};
    auto stats=std::make_unique<Metrics>();
    Engine<Alarm,ShadowPort> e(m,r,{},port,*stats,stop);
    auto& a=e.d.strategy;
    auto t=Clock::now();
    a.cancel=test=="timer_cancel";
    a.rearm=test=="timer_callback";
    e.d.timer=t;
    if (!a.rearm) e.defer(ExecEvent{});
    e.tick(t);
    CHECK(a.fired==1);
    e.tick(t+499ms);
    CHECK(a.fired==1);
    e.tick(t+500ms);
    CHECK(a.fired==(a.cancel ? 1u : 2u) && e.d.timer==Time::max());
}
} // namespace

int main(int argc,char** argv) try {
    CHECK(argc==2);
    std::string_view test=argv[1];
    if (test=="admission" || test=="expiry" || test=="exchange_time") staging(test);
    else if (test.starts_with("timer_")) timer(test);
    else matching(test);
    std::cout<<"PASS "<<test<<'\n';
} catch (const std::exception& e) {
    std::cerr<<argv[1]<<" failed  "<<e.what()<<'\n';
    return 1;
}
