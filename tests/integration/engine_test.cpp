#include "strategy/strategy_engine.hpp"
#include "strategy/strategy_registry.hpp"
#include "simulation/paper_port.hpp"
#include "adapters/okx/signal_warmup.hpp"
#include "fixtures/fixtures.hpp"
#include "fixtures/count_allocations.hpp"
using namespace dt;
using namespace dt::strategy;
using namespace std::chrono_literals;
#define CHECK(x) do {if (!(x)) std::abort();} while(false)
struct Local {
    static constexpr std::string_view name="test";
    bool inside=false;
    unsigned callbacks=0;
    explicit Local(Parameters) {}
    void on_quote(Context& c,const Quote&) noexcept {
        inside=true;
        c.place({Side::buy,200*unit,unit,OrderType::limit});
        c.place({Side::buy,101*unit,unit,OrderType::ioc});
        inside=false;
    }
    void on_exec(Context&,const ExecEvent& e) noexcept {
        CHECK(!inside);
        if (e.kind==ExecKind::reject) CHECK(e.local && e.id==0);
        ++callbacks;
    }
};
int main() {
    auto m=Market(Venue::okx_spot).public_feed();
    Rules r{unit,unit,unit,2*unit};
    r.inst_id_code=1;
    auto stats=std::make_unique<Metrics>();
    RunStop stop{};
    PaperPort port(m,r);
    Engine<Local,PaperPort> engine(m,r,{},port,*stats,stop);
    auto t=Clock::now();
    Quote q{100*unit,101*unit,unit,unit,1,t,1000,m.key()};
    Level bid{q.bid,unit,1},ask{q.ask,unit,1};
    auto& b=engine.d.book;
    b.apply_levels({m,true,-1,1,1000,{&bid,1},{&ask,1},t});
    port.on_book(b,BookEvent::snapshot);
    Count alloc;
    count(alloc,[&] {
        engine.quote(q,t,t,t);
        CHECK(engine.d.strategy.callbacks==3 && engine.d.position.net==unit && !engine.d.active);
        auto fok=materialize({Side::buy,q.ask,unit,OrderType::fok},port.key(1));
        CHECK(port.place(fok,q)==Block::none && port.find(fok.id)->report.state==State::canceled);
        auto limit=materialize({Side::buy,q.bid,unit,OrderType::limit},port.key(2));
        CHECK(port.place(limit,q)==Block::none && port.find(limit.id)->report.state==State::live);
        CHECK(port.place(limit,q)==Block::invalid);
        auto cross=materialize({Side::sell,q.bid,unit,OrderType::ioc},port.key(3));
        CHECK(port.place(cross,q)==Block::risk && !port.find(cross.id));
        port.on_trade({1,1001,Side::sell,q.bid,2*unit,m.key()});
        CHECK(port.find(limit.id)->report.state==State::filled);
        engine.tick(t+3s);
        CHECK(engine.d.status.reason==Block::stale);
    });
    CHECK(!alloc.calls);
    // The const generator only sees a copied quote and its own scratch.
    auto rules=fixtures::filters(m.venue);
    rules.inst_id_code=1;
    SignalWarmup warmer(m,rules);
    warmer.remember(fixtures::okx_frame);
    Imbalance signal({});
    signal.bid=signal.ask=1;
    auto before=engine.d.position.net;
    auto seq=engine.serial;
    count(alloc,[&] {
        for (int i=0;i<1000;++i) CHECK(warmer.run(signal));
    });
    CHECK(signal.bid==1 && signal.ask==1 && before==engine.d.position.net && seq==engine.serial);
    CHECK(!engine.d.active && !alloc.calls && engine.parents.all().empty() && !stop.load());
}
