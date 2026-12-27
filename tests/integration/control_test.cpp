#include "runtime/control.hpp"
#include "strategy/strategy_registry.hpp"
#include "strategy/strategy_engine.hpp"
#include "runtime/strategy_run.hpp"
#include <fstream>
#include <unistd.h>
#include <iostream>
using namespace dt;
using namespace dt::strategy;
using namespace std::chrono_literals;
#define CHECK(x) do {if (!(x)) std::abort();} while(false)
struct Sink {
    static constexpr bool paper=false,shadow=false;
    ManagedOrder entry{};
    bool live=true,fresh=true;
    std::int64_t cancel_code{};
    bool prepared(Time) const {return fresh;}
    std::int64_t take_cancel_error(Id) {return std::exchange(cancel_code,0);}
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
    RunStop stop{};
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
    port.fresh=false;
    port.cancel_code=51401;
    e.refresh();
    e.collect();
    CHECK(e.tail==2 && std::get<ExecEvent>(e.pending[1]).kind==ExecKind::cancel_reject);
    CHECK(std::get<ExecEvent>(e.pending[1]).code==51401);
    e.tick(t);
    CHECK(p->phase==Phase::paused && port.sends==1);
    port.fresh=true;
    e.tick(t);
    CHECK(e.d.status.ready() && p->phase==Phase::working);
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
    port.live=false;
    e.tick(t);
    e.intent({Operation::cancel,2,{},{}});
    CHECK(port.cancels==2);
    ++port.gen;
    port.live=true;
    e.tick(t);
    e.tick(t);
    CHECK(port.cancels==3);
    command();
    CHECK(port.cancels==3 && e.parents.find(8)->phase==Phase::canceling);
    port.live=false;
    ++port.gen;
    port.entry.report.state=State::canceled;
    port.entry.update_ms=12345;
    port.live=true;
    e.collect();
    CHECK(!e.d.active && e.tail==2 && std::get<ExecEvent>(e.pending[0]).exchange_ms==12345);
    e.tick(t);
    CHECK(port.cancels==3);
    e.cancel(2);
    CHECK(e.tail==1 && std::get<ExecEvent>(e.pending[0]).local);
    for (auto invalid:{"stop now","BTC set x=z","BTC submit 1 twap buy 0 1 3 2 0","unknown"})
        CHECK(!parse_command(invalid));
    // Exercise the real line reader and executor handoff without a socket.
    {
        int pipefd[2];
        int old=::dup(STDIN_FILENO);
        CHECK(old>=0 && !::pipe(pipefd) && ::dup2(pipefd[0],STDIN_FILENO)>=0);
        ::close(pipefd[0]);
        constexpr std::string_view text="BTC cancel 8\nstop\n";
        CHECK(::write(pipefd[1],text.data(),text.size())==ssize_t(text.size()));
        ::close(pipefd[1]);
        boost::asio::io_context loop;
        auto guard=boost::asio::make_work_guard(loop);
        auto owner=std::this_thread::get_id();
        RunStop kill{};
        unsigned received{};
        {
            Control input(true,1,kill);
            input.attach(m,loop,[&](Command c){
                CHECK(std::this_thread::get_id()==owner);
                CHECK(!received ? c.kind==CommandKind::cancel && c.id==8 : c.kind==CommandKind::stop);
                ++received;
            });
            CHECK(loop.run_one_for(3s)==1 && loop.run_one_for(3s)==1 && kill && received==2);
            input.detach(loop);
        }
        CHECK(::dup2(old,STDIN_FILENO)>=0);
        ::close(old);
    }
    Options o;
    o.strategy="sample";
    Keys fake;
    Symbol s{m};
    try {run({&s,1},o,&fake);return 1;} catch(const ApiError&) {}
    std::cout<<"PASS commands, partial fills, recovery, kill and per-generation cancellation\n";
}
