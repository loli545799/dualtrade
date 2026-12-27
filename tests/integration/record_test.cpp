#include "strategy/strategy_engine.hpp"
#include "strategy/strategy_registry.hpp"
#include "simulation/shadow_port.hpp"
#include "fixtures/fixtures.hpp"
#include "fixtures/count_allocations.hpp"
#include <sstream>
#include <filesystem>
#include <unistd.h>
using namespace dt;
using namespace dt::strategy;
int main() {
    auto dir=std::filesystem::temp_directory_path()/("dualtrade-"+std::to_string(getpid()));
    auto file=(dir/"worker-0.dts").string();
    auto recorder=std::make_unique<Recorder>(dir.string(),0);
    auto m=Market(Venue::okx_spot).public_feed();
    auto r=fixtures::filters(m.venue);
    r.inst_id_code=1;
    auto stats=std::make_unique<Metrics>();
    RunStop kill{};
    ShadowPort port(m,r);
    Engine<Imbalance,ShadowPort> engine(m,r,{},port,*stats,kill);
    engine.tape={recorder.get(),0};
    engine.tape.setup(m,r,{});
    engine.observing=true;
    Quote q=fixtures::quote(m.venue);
    q.source=m.key();
    auto t=q.received;
    Level bid{q.bid,unit*4,1},ask{q.ask,unit,1};
    BookUpdate update{m,true,-1,1,1000,{&bid,1},{&ask,1},t};
    // The next boot may have a much smaller monotonic clock value.
    update.received=t+std::chrono::hours(24);
    if (engine.d.book.try_levels(update)!=BookEvent::malformed) return 3;
    Count alloc;
    count(alloc,[&] {
        engine.now=t;
        engine.tape.levels(update);
        engine.callback(engine.d.book.try_levels_at(update,update.received),2);
        engine.callback(Trade{1,1001,Side::buy,q.bid,unit,m.key()});
        for (unsigned i=0;i<100;++i) {
            q.sequence=i+1;
            engine.quote(q,t,t,t);
        }
    });
    if (alloc.calls || recorder->finish() || stats->orders!=100) return 1;
    std::ostringstream a,b;
    replay(file,"imbalance",a);
    replay(file,"imbalance",b);
    if (a.str()!=b.str() || a.str().find("intents=100 ")==std::string::npos) return 2;
    std::filesystem::resize_file(file,std::filesystem::file_size(file)-1);
    bool rejected=false;
    try {replay(file,"imbalance",b);} catch (const ApiError&) {rejected=true;}
    std::filesystem::remove(file);
    std::filesystem::remove(dir);
    std::cout<<a.str();
    return !rejected;
}
