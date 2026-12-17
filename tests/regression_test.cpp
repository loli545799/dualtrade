#include "strategy_engine.hpp"
#include "paper_port.hpp"
#include "dualtrade/runner.hpp"
#include "ws_fixture.hpp"
#include <thread>
#include <filesystem>
#include <unistd.h>
#include "dualtrade/journal.hpp"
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
    unsigned n{},pauses{};
    void on_parent(Context&,const ParentEvent& event) noexcept {pauses+=event.kind==ParentKind::paused;}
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
    std::optional<WsOrders> ws;
    Time admitted{};
    unsigned generation() const {return 1;}
    bool connected() const {return bool(ws);}
    Routed() {
        gateway.orders().reserve(40,40);
        open();
    }
    void open() {
        ws.emplace(gateway,writes,[](bool){});
        ws->schedule(places,cancels);
        ws->receive(ws_fixture::subscribe(api.m),{});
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
        auto result=RiskProbe::place(*ws,order,q,admitted);
        if (result!=Block::none) lane.settle(0,0,State::rejected,id);
        return result;
    }
    Block cancel(const Order& order) {return ws->stage(Action::cancel,order,{}) ? Block::none : Block::risk;}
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
        CHECK(RiskProbe::place(*port.ws,early,q,s.t+200ms-1ns)==Block::risk);
        CHECK(RiskProbe::place(*port.ws,first,q,s.t+200ms)==Block::invalid);
        s.t+=200ms;
        port.admitted=s.t;
        auto& p=s.start();
        CHECK(p.phase==Phase::working && p.child && port.ws->waiting()==2);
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
        CHECK(port.ws->waiting()==1);
        std::this_thread::sleep_for(1550ms);
        port.ws->pump();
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
void drop(bool published) {
    Routed port;
    Scenario s(port.api.m,port.rules,port);
    auto& e=s.e;
    auto path=std::filesystem::temp_directory_path()/("orders-"+std::to_string(getpid()));
    Journal log(port.api.m,path.string());
    for (unsigned i=0;i<3;++i) {
        port.admitted=s.t+200ms*i;
        e.tick(port.admitted);
        log.record(std::string(port.key(i)),"reserved");
        e.intent({Operation::place,0,{Side::buy,s.q.bid,unit/10,OrderType::post_only},{}});
        if (!i && published) port.ws->pump();
    }
    CHECK(e.d.active==3 && port.ws->waiting()==(published ? 2u : 3u));
    port.ws.reset();
    e.tick(s.t+600ms);
    CHECK(e.d.active==unsigned(published) && port.risk.charged()==(published ? 10*unit : 0));
    for (unsigned i=unsigned(published);i<3;++i) {
        auto& r=port.find(port.key(i))->report;
        CHECK(r.state==State::rejected);
        log.record(std::string(port.key(i)),name(r.state),r.filled);
    }
    CHECK(log.unresolved().size()==unsigned(published));
    std::filesystem::remove(path);
    RecoveryGate gate(port.gateway);
    port.open();
    auto batch=gate.subscribed();
    batch.pending={200,R"({"code":"0","data":[]})"};
    CHECK(batch.active.size()==unsigned(published));
    if (published) {
        batch.replies.push_back({200,R"({"code":"51603","data":[]})"});
        bool threw=false;
        try {gate.complete(batch);} catch (const std::exception&) {threw=true;}
        CHECK(threw && !gate.ready() && port.find(port.key(0))->report.state==State::unknown);
    } else {
        CHECK(gate.complete(batch) && gate.ready());
        CHECK(e.d.strategy.n==3);
        for (unsigned i=0;i<3;++i) {
            auto ev=e.d.strategy.exec[i];
            CHECK(ev.local && ev.code==std::int64_t(Block::recovering));
        }
        port.admitted=s.t+800ms;
        e.tick(port.admitted);
        e.intent({Operation::place,0,{Side::buy,s.q.bid,unit/10,OrderType::post_only},{}});
        CHECK(e.d.active==1 && e.serial==4);
    }
}

void cancel_full() {
    Routed port;
    Scenario s(port.api.m,port.rules,port);
    port.admitted=s.t;
    auto& p=s.start();
    for (int i=0;i<31;++i) {
        auto id=fixtures::id;
        id.replace(24,2,std::to_string(i+10));
        Order o{id,Side::buy,100*unit,unit};
        port.gateway.orders().apply(o,{State::live,0});
        CHECK(port.ws->stage(Action::cancel,o,{}));
    }
    CHECK(port.ws->waiting()==32);
    s.e.cancel(p.child);
    CHECK(p.cancels==0);
    port.ws->pump();
    auto size=port.ws->waiting();
    CHECK(size<32);
    s.e.tick(s.t+1ms);
    s.e.tick(s.t+2ms);
    CHECK(p.cancels==1 && port.ws->waiting()==size+1);
}
void exposure(std::string_view test) {
    const auto m=Market(test=="swap_cap" ? Venue::okx_swap : Venue::okx_spot).public_feed();
    constexpr Fixed lot=unit/1000;
    Rules r{unit,lot,lot,unit};
    PaperPort port(m,r);
    Scenario s(m,r,port);
    auto& e=s.e;
    e.initialize_position({unit,0,0,0,0,false});
    s.q.bid=49999*unit;
    s.q.ask=50000*unit;
    e.quote(s.q,s.t,s.t,s.t);
    auto check=[&](Side side,Fixed qty) {
        return e.check(materialize({side,side==Side::buy ? s.q.bid : s.q.ask,qty,OrderType::post_only},placeholder));
    };
    if (test=="swap_cap") {
        CHECK(check(Side::buy,lot)==Block::risk);
        return;
    }
    CHECK(check(Side::buy,lot)==Block::none);
    CHECK(e.d.position.net==unit && !e.d.position.basis_known);
    for (auto side:{Side::buy,Side::sell}) {
        e.d.position.net=unit+(side==Side::buy ? 4 : -4)*lot;
        CHECK(check(side,lot)==Block::none && check(side,2*lot)==Block::risk);
        e.d.working[0]={1,0,{side,s.q.bid,2*lot,OrderType::post_only},lot,State::partial};
        e.d.active=1;
        CHECK(check(side,lot)==Block::risk);
        CHECK(check(side==Side::buy ? Side::sell : Side::buy,lot)==Block::none);
        e.d.active=0;
    }
}

void budget() {
    auto m=Market(Venue::okx_spot).public_feed();
    Rules r{unit,unit/10,unit/10,3*unit};
    PaperPort port(m,r);
    Scenario s(m,r,port);
    auto& e=s.e;
    s.q.bid=99*unit;
    s.q.ask=100*unit;
    ParentRequest req{1,Algorithm::iceberg,Side::sell,25*unit/10,s.q.ask,15*unit/10,s.t,s.t+10s,1,1,false};
    auto p=e.parents.submit(req,s.q,r,s.t);
    CHECK(p);
    auto first=p->plan(s.t,s.q,r);
    CHECK(first.order.size==15*unit/10);
    p->placed(1,first);
    CHECK(p->update(1,{},Report{State::canceled,unit,100*unit}));
    s.q.bid=150*unit;
    s.q.ask=151*unit;
    auto second=p->plan(s.t+1s,s.q,r);
    CHECK(second.action==Plan::place && second.order.size==9*unit/10);
    p->placed(2,second);
    CHECK(p->update(2,{},Report{State::filled,second.order.size,second.order.price}));
    CHECK(p->value<=__int128_t(safety::parent_cap)*unit);
    e.d.quote=s.q;
    e.tick(s.t+1s);
    CHECK(!p->child && p->phase==Phase::paused && p->reason==Reason::budget);
    e.tick(s.t+1s);
    CHECK(e.d.strategy.pauses==1);
    s.q.bid=99*unit;
    s.q.ask=100*unit;
    auto third=p->plan(s.t+2s,s.q,r);
    CHECK(third.action==Plan::place && third.order.size==unit/10 && p->phase==Phase::working);
}
} // namespace

int main(int argc,char** argv) try {
    CHECK(argc==2);
    std::string_view test=argv[1];
    if (test=="admission" || test=="expiry" || test=="exchange_time") staging(test);
    else if (test.starts_with("timer_")) timer(test);
    else if (test.starts_with("drop_")) drop(test=="drop_published");
    else if (test=="cancel_full") cancel_full();
    else if (test=="parent_budget") budget();
    else if (test.ends_with("_cap")) exposure(test);
    else matching(test);
    std::cout<<"PASS "<<test<<'\n';
} catch (const std::exception& e) {
    std::cerr<<argv[1]<<" failed  "<<e.what()<<'\n';
    return 1;
}
