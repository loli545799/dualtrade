#include "strategy/strategy_engine.hpp"
#include "simulation/shadow_port.hpp"
#include "fixtures/count_allocations.hpp"
#include "simulation/paper_port.hpp"
#include "dualtrade/runner.hpp"
#include "fixtures/ws_fixture.hpp"
#include <thread>
#include "adapters/okx/strategy_market.hpp"
#include <sstream>

namespace dt::profile {
struct MinutesProbe {
    static unsigned lost(bool partial) {
        Minutes m(0,affinity());
        m.output_.request_stop();
        m.output_.join(); // Deterministically hold all four published rows.
        auto start=Clock::now();
        m.start(start);
        for (int i=0;i<4;++i) m.add(start+std::chrono::minutes(i),1);
        auto last=start+std::chrono::minutes(4);
        if (partial) m.add(last,2);
        m.finish(last+std::chrono::seconds(1));
        m.finish(last+std::chrono::seconds(1));
        return m.lost_;
    }
};
}

namespace dt::strategy {
struct RecordProbe {
    static void pause(Recorder& r) {r.writer_.request_stop(); r.writer_.join();}
    static void drain(Recorder& r) {
        r.writer_=std::jthread([&r](std::stop_token s){r.write(s);});
    }
};
}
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
    unsigned n{},pauses{},orders{},count{};
    unsigned books{},quotes{},seen{};
    void on_book(Context&,const DepthBook&,BookEvent) noexcept {++books;seen=count;}
    void on_quote(Context&,const Quote&) noexcept {++quotes;seen=count;}
    std::array<FeedStatus,16> events{};
    std::array<Health,16> link{};
    void on_status(Context&,const FeedStatus& f) noexcept {
        if (count<events.size()) events[count++]=f;
        if (f.channel==Channel::orders && orders<link.size()) link[orders++]=f.state;
    }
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
    RunStop kill{};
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
    RunStop stop{};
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
struct Network:Routed {
    bool live=true,fresh=true,ambiguous=false;
    void service() {}
    bool prepared(Time) const {return fresh;}
    bool connected() const {return live;}
    Block result(Block status) {
        if (status!=Block::none || !ambiguous) return status;
        live=false;
        return Block::unknown;
    }
    Block place(const Order& o,const Quote& q) {return result(Routed::place(o,q));}
    Block cancel(const Order& o) {return result(Routed::cancel(o));}
};

void notice(std::string_view test) {
    Network port;
    Scenario s(port.api.m,port.rules,port);
    auto& e=s.e;
    auto& observer=e.d.strategy;
    observer.count=0;
    port.admitted=s.t;
    port.ambiguous=test=="place_gap";
    auto& p=s.start();
    CHECK(p.child && e.d.active==1);
    if (test=="stale_cancel") {
        port.fresh=false;
        e.tick(s.t+3s);
        CHECK(e.d.status.reason==Block::recovering && p.cancels==1);
        CHECK(observer.count==1 && observer.events[0].channel==Channel::bbo && observer.events[0].state==Health::stale);
        return;
    }
    if (test=="cancel_gap") {
        port.ambiguous=true;
        e.cancel(p.child);
        e.tick(s.t);
    }
    port.live=true;
    e.tick(s.t+1ms);
    CHECK(observer.orders==2 && observer.link[0]==Health::gap && observer.link[1]==Health::live);
}

void fatal() {
    auto m=Market(Venue::okx_spot).public_feed();
    Rules r{unit,unit,unit,unit};
    r.inst_id_code=1;
    ShadowPort port(m,r);
    Scenario a(m,r,port);
    Engine<Watch,ShadowPort> other(m,r,{},port,*a.metrics,a.kill);
    Command resume{};
    resume.kind=CommandKind::resume;
    Command stop{};
    stop.kind=CommandKind::stop;
    other.command(stop,a.t);
    CHECK(a.kill.load());
    other.command(resume,a.t);
    CHECK(!a.kill.load());
    for (unsigned i=0;i<=128;++i) a.e.defer(Timer{});
    CHECK(a.e.failed && a.kill.load());
    other.command(resume,a.t);
    CHECK(a.kill.load() && other.d.status.reason==Block::risk);
}

void fill_value() {
    Report before{State::partial,unit};
    Report after{State::filled,3*unit,101*unit,102*unit,2*unit};
    auto d=execution_delta(before,after);
    CHECK(d && d->value==__int128_t(102*unit)*2*unit && !d->derived);
    after.fill_price=0;
    CHECK(!execution_delta(before,after));
}

void epochs() {
    auto m=Market(Venue::okx_spot).public_feed();
    Rules r{unit,unit,unit,unit};
    r.inst_id_code=1;
    ShadowPort port(m,r);
    Scenario s(m,r,port);
    auto& e=s.e;
    auto& o=e.d.strategy;
    e.observing=true;
    for (int scenario=0;scenario<4;++scenario) {
        const bool bbo=scenario<2, bad=scenario==3;
        const auto channel=bbo ? Channel::bbo : Channel::books;
        profile::FrameWindow window{};
        MarketFlow flow(e,window,2,true);
        unsigned ts=100;
        auto send=[&](int id) {
            std::ostringstream msg;
            msg<<R"({"arg":{"channel":")"<<(bbo?"bbo-tbt":"books5")
               <<R"(","instId":"BTC-USDT"},"data":[{"bids":[["100","1","0","1"]],"asks":[[")"
               <<(bad && id==3 ? "99":"101")<<R"(","1","0","1"]],"ts":")"
               <<++ts<<R"(","seqId":)"<<id<<"}]}";
            return bbo ? flow.quote(0,msg.str(),Clock::now()) : flow.book(0,msg.str(),Clock::now());
        };
        for (int id:{100,1,2}) CHECK(send(id)==WireStatus::ok);
        if (scenario==1) {
            e.d.quote.received-=3s;
            e.tick(Clock::now());
            CHECK(e.bbo_stale && o.count && o.events[o.count-1].state==Health::stale);
        }
        auto before=o.books+o.quotes;
        o.count=o.seen=0;
        CHECK(send(3)==(bad ? WireStatus::gap : WireStatus::ok));
        CHECK(o.events[0].channel==channel && o.events[0].state==Health::resync);
        CHECK((bbo ? flow.bbo : flow.five).epochs()==1);
        if (bad) {
            CHECK(o.count==1 && o.books+o.quotes==before && !e.d.book.ready());
        } else {
            CHECK(o.count==2 && o.events[1].channel==channel && o.events[1].state==Health::live);
            CHECK(o.books+o.quotes==before+1 && o.seen==2);
            CHECK(send(4)==WireStatus::ok && o.count==2);
        }
    }
    CHECK(e.metrics.epochs==4);
}

void recording(bool overflow) {
    auto path=std::filesystem::temp_directory_path()/("tape-"+std::to_string(getpid()));
    auto file=(path/"worker-0.dts").string();
    auto rec=std::make_unique<Recorder>(path.string(),0);
    Routed port;
    Scenario s(port.api.m,port.rules,port);
    auto& e=s.e;
    if (overflow) RecordProbe::pause(*rec);
    e.tape={rec.get(),0};
    e.tape.setup(port.api.m,port.rules,{});
    e.callback(Timer{});
    std::ostringstream out;
    if (overflow) {
        for (unsigned i=0;i<16386;++i) e.callback(Timer{});
        RecordProbe::drain(*rec);
        CHECK(rec->finish()==7);
        std::string message;
        try {replay(file,"imbalance",out);} catch(const ApiError& ex) {message=ex.what();}
        CHECK(message=="recording lost 7 records");
    } else {
        port.admitted=s.t;
        for (auto qty:{Fixed(0),unit})
            e.intent({Operation::place,0,{Side::buy,s.q.bid,qty,OrderType::post_only},{}});
        CHECK(!rec->finish() && e.d.active==1);
        std::fstream in(file,std::ios::in|std::ios::out|std::ios::binary);
        Record row;
        Id rejected{};
        bool verified=false;
        while (in.read(reinterpret_cast<char*>(&row),sizeof row)) if (row.tag==Tag::child) {
            auto sub=row.get<Submission>();
            if (sub.result!=Block::none) {rejected=sub.id; continue;}
            CHECK(rejected && sub.id==1 && rejected!=sub.id);
            replay(file,"imbalance",out);
            // Valid checksum, but a duplicated child ID must still fail replay.
            sub.id=rejected;
            std::memcpy(row.data.data(),&sub,sizeof sub);
            row.checksum=row.hash();
            in.seekp(-std::streamoff(sizeof row),std::ios::cur);
            in.write(reinterpret_cast<const char*>(&row),sizeof row);
            in.close();
            try {replay(file,"imbalance",out);} catch(const ApiError&) {verified=true;}
            break;
        }
        CHECK(verified);
    }
    std::filesystem::remove(file);
    std::filesystem::remove(path);
}
void reductions() {
    auto m=Market(Venue::okx_spot).public_feed();
    Rules rules{unit,1,1,unit};
    MatchingEngine match(m,rules);
    match.reserve_orders(8,8);
    match.prime();
    DepthBook book(m);
    auto t=Clock::now();
    Level bid{100*unit,20000,1},ask{101*unit,unit,1};
    auto start=book.apply_levels({m,true,-1,1,1000,{&bid,1},{&ask,1},t});
    match.on_book(book,start);
    auto order=materialize({Side::buy,bid.price,unit,OrderType::post_only},placeholder);
    match.post(book,order,1000);
    Count alloc;
    count(alloc,[&] {
        for (int i=1;i<=16000;++i) {
            --bid.size;
            auto update=book.apply_levels({m,false,i,i+1,1000+i,{&bid,1},{},t});
            match.on_book(book,update);
        }
    });
    CHECK(!alloc.calls);
    // A late trade behind the decrements must not advance us twice.
    match.on_trade({1,1001,Side::sell,bid.price,16000,m.key()});
    match.on_trade({2,17001,Side::sell,bid.price,4000,m.key()});
    CHECK(match.fills().empty());
    match.on_trade({3,17002,Side::sell,bid.price,1,m.key()});
    CHECK(match.fills().size()==1 && match.fills().front().size==1);
}
void paper_path(bool cross) {
    auto m=Market(Venue::okx_spot).public_feed();
    Rules r{unit,unit,unit,2*unit};
    PaperPort port(m,r);
    Scenario s(m,r,port);
    profile::FrameWindow window{};
    MarketFlow flow(s.e,window,2,false);
    const auto read=cross ? s.t : s.t-5s;
    for (unsigned lane:{0,1}) {
        CHECK(flow.book(lane,R"({"arg":{"channel":"books","instId":"BTC-USDT"},"action":"snapshot","data":[{"bids":[["100","1","0","1"]],"asks":[["102","1","0","1"]],"ts":"100","seqId":100,"prevSeqId":-1}]})",read)==WireStatus::ok);
        CHECK(flow.book(lane,R"({"arg":{"channel":"books","instId":"BTC-USDT"},"action":"update","data":[{"bids":[],"asks":[],"ts":"101","seqId":100,"prevSeqId":100}]})",s.t)==WireStatus::ok);
    }
    CHECK(s.e.d.book.top().received==read);
    s.e.observing=true;
    CHECK(flow.quote(0,R"({"arg":{"channel":"bbo-tbt","instId":"BTC-USDT"},"data":[{"bids":[["100","1","0","1"]],"asks":[["101","1","0","1"]],"ts":"102","seqId":102}]})",Clock::now())==WireStatus::ok);
    s.t=Clock::now();
    if (cross) {
        // The decision BBO can lead depth. Rest our bid strictly inside 100/102.
        s.q=s.e.d.quote;
        s.q.bid=101*unit;
        s.q.ask=102*unit;
        s.e.quote(s.q,s.t,s.t,s.t);
    }
    auto& p=s.start();
    CHECK(p.child && p.phase==Phase::working);
    if (!cross) return;
    auto& e=s.e;
    auto next=s.t+200ms;
    CHECK(e.d.book.top().bid==100*unit && e.d.book.top().ask==102*unit);
    CHECK(e.d.active==1 && e.d.working[0].order.price==101*unit);
    e.d.quote.bid=100*unit;
    e.d.quote.ask=101*unit;
    auto* other=e.parents.submit({2,Algorithm::twap,Side::sell,unit,101*unit,0,next,next+1s,1,1,false},e.d.quote,r,next);
    CHECK(other);
    e.tick(next);
    CHECK(p.child && p.phase==Phase::working && other->phase==Phase::working && !other->child);
    auto& w=e.d.strategy;
    CHECK(w.n>=2 && w.exec[w.n-2].state==State::accepted && w.exec[w.n-1].state==State::canceled);
    CHECK(e.d.active==1 && port.find(port.key(1)) && port.find(port.key(1))->report.state==State::canceled);
    next+=200ms;
    e.d.quote=s.q;
    auto* sweep=e.parents.submit({3,Algorithm::twap,Side::sell,unit,101*unit,0,next,next+1s,1,1,true},e.d.quote,r,next);
    CHECK(sweep && next>=e.next);
    auto before=w.n;
    e.tick(next);
    CHECK(w.n==before+1 && w.exec[before].parent==3 && w.exec[before].local &&
          w.exec[before].kind==ExecKind::reject && w.exec[before].code==std::int64_t(Block::risk));
    CHECK(!sweep->child && sweep->phase==Phase::working && sweep->retry==next+200ms);
    CHECK(e.d.active==1 && p.child);
    for (auto type:{OrderType::ioc,OrderType::limit,OrderType::fok})
        CHECK(port.place(materialize({Side::sell,101*unit,unit,type},port.key(2)),e.d.quote)==Block::risk);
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
    else if (test=="stale_cancel" || test.ends_with("_gap")) notice(test);
    else if (test=="fatal_stop") fatal();
    else if (test=="fill_value") fill_value();
    else if (test=="epochs") epochs();
    else if (test=="minutes") {
        CHECK(profile::MinutesProbe::lost(true)==1);
        CHECK(profile::MinutesProbe::lost(false)==0);
    }
    else if (test.starts_with("record_")) recording(test=="record_loss");
    else if (test=="reductions") reductions();
    else if (test=="quiet_depth" || test=="self_cross") paper_path(test=="self_cross");
    else matching(test);
    std::cout<<"PASS "<<test<<'\n';
} catch (const std::exception& e) {
    std::cerr<<argv[1]<<" failed  "<<e.what()<<'\n';
    return 1;
}
