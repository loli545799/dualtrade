#include "dualtrade/ws_orders.hpp"
#include "ws_fixture.hpp"
#include "count_allocations.hpp"
#include <sstream>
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
        writes.complete(Clock::now());
        if (log.count()!=unsigned(i>=1)) throw std::runtime_error("unrelated write timed");
    }
    std::ostringstream os;
    log.print(os,"fixture");
    if (os.str().find("segment=t0-t3 n=1")==std::string::npos) std::abort();
}

int main() {
    queue_test();
    constexpr unsigned repetitions=100000;
    Market m(Venue::okx_spot);
    auto rules=fixtures::filters(m.venue);
    ClientId id(fixtures::id);
    LatencyLog log(repetitions);
    Fixed hash=0;
    auto measure=[&] {
        Quote q;
        auto start=Clock::now();
        if (try_quote(m,fixtures::okx_frame,q)!=WireStatus::ok) std::abort();
        auto order=sample_order(m,rules,q,id);
        auto decision=Clock::now();
        log.add({start,q.received,decision,{}});
        hash+=order.size;
    };
    for (int i=0;i<1024;++i) measure();
    log=LatencyLog(repetitions);
    Count allocations;
    count(allocations,[&]{for (unsigned i=0;i<repetitions;++i) measure();});
    if (allocations.calls || !hash || log.count()!=repetitions) std::abort();
    log.print(std::cout,m.symbol);
    std::cout<<"OFFLINE allocations="<<allocations.calls<<" hash="<<hash<<'\n';
}
