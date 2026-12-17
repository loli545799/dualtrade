#include "control.hpp"
#include "strategy_engine.hpp"
#include "strategy_run.hpp"
#include <fstream>
#include <iostream>
using namespace dt;
using namespace dt::strategy;
using namespace std::chrono_literals;
#define CHECK(x) do {if (!(x)) std::abort();} while(false)
struct Sink {
    static constexpr bool paper=false,shadow=false;
    ManagedOrder entry{};
    bool live=true;
    unsigned gen=1,sends{},cancels{};
    bool connected() const {return live;}
    unsigned generation() const {return gen;}
    ClientId key(unsigned i) {
        ClientId id(placeholder);
        id.back()=char('0'+i);
        return id;
    }
    void service(){}
    Block place(const Order& o,const Quote&) {
        entry={o,{}};
        ++sends;
        return Block::unknown;
    }
    Block cancel(const Order&) {++cancels;return Block::none;}
    void settle(const Order&,const Report&) {}
    const ManagedOrder* find(std::string_view) const {return &entry;}
};
int main(int argc,char** argv) {
    CHECK(argc==2);
    std::ifstream lines(argv[1]);
    Market m=Market(Venue::okx_swap).public_feed();
    Rules r{unit/10,unit/100,unit/100,10*unit};
    r.inst_id_code=17;
    auto stats=std::make_unique<Metrics>();
    std::atomic<bool> stop{};
    Sink port;
    Engine<Imbalance,Sink> e(m,r,{},port,*stats,stop);
    Time t=Time{}+10s;
    e.quote({100*unit,101*unit,unit,unit,1,t,1,m.key()},t,t,t);
    auto command=[&] {
        std::string line;
        CHECK(std::getline(lines,line));
        auto input=parse_command(line);
        CHECK(input);
        e.command(input->cmd,t);
    };
    command();
    auto p=e.parents.find(7);
    CHECK(p && p->working==3*unit/100 && port.sends==1);
    port.live=false;
    e.tick(t+1200ms);
    CHECK(p->phase==Phase::paused && port.sends==1 && !port.cancels);
    port.live=true;
    ++port.gen;
    port.entry.report={State::partial,unit/100,100*unit,100*unit,unit/100};
    t+=1300ms;
    e.tick(t);
    e.tick(t);
    CHECK(port.cancels==1 && p->working==2*unit/100 && p->filled==unit/100);
    command();
    CHECK(e.d.strategy.p.quantity==1000000);
    command();
    CHECK(stop && p->phase==Phase::canceling && port.cancels==1);
    ++port.gen;
    e.tick(t);
    e.tick(t);
    CHECK(port.cancels==2 && port.sends==1);
    port.entry.report.state=State::canceled;
    e.tick(t);
    CHECK(p->phase==Phase::done && p->reason==Reason::canceled);
    command();
    CHECK(!stop);
    command();
    CHECK(port.sends==2);
    command();
    CHECK(port.cancels==3 && e.parents.find(8)->phase==Phase::canceling);
    for (auto invalid:{"stop now","BTC set x=z","BTC submit 1 twap buy 0 1 3 2 0","unknown"})
        CHECK(!parse_command(invalid));
    Options o;
    o.strategy="sample";
    Keys fake;
    Symbol s{m};
    try {run({&s,1},o,&fake);return 1;} catch(const ApiError&) {}
    std::cout<<"PASS commands, partial fills, recovery, kill and per-generation cancellation\n";
}
