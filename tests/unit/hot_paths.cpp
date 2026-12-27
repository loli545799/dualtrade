// Use fixed inputs for callback, copy and wire-path timing.
#include "dualtrade/ws_orders.hpp"
#include "dualtrade/depth.hpp"
#include "fixtures/ws_fixture.hpp"
#include "fixtures/count_allocations.hpp"
#include <array>
#include <charconv>
#include <iostream>

namespace {
using namespace dt;
using namespace ws_fixture;
template<class F> void sample(std::string_view label, F body) {
    constexpr unsigned n=20000;
    std::vector<std::int64_t> times(n);
    std::uint64_t hash=0;
    Count alloc;
    for (unsigned i=0;i<256;++i) hash+=body(i);
    count(alloc,[&]{for (unsigned i=0;i<512;++i) hash+=body(i);});
    for (unsigned i=0;i<n;++i) {
        auto start=Clock::now();
        hash+=body(i);
        times[i]=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count();
    }
#ifdef DT_ENFORCE
    if (label.ends_with("_bad") && hash!=n+768) throw std::runtime_error("malformed frame accepted");
    if (alloc.calls) throw std::runtime_error("unexpected hot path allocations");
#endif
    std::sort(times.begin(),times.end());
    std::cout<<label<<" n="<<n<<" p50_ns="<<times[n/2-1]<<" p99_ns="<<times[n*99/100-1]
             <<" hash="<<hash<<" alloc512="<<alloc.calls<<'\n';
}

template<class F> [[gnu::noinline]] auto deliver(F& callback, WsOrders& ws, std::array<Quote,64>& quotes) {
    for (auto& q:quotes) callback(ws,q);
}
}

int main() {
    Mock mock;
    Gateway gateway({mock.m,mock},fixtures::keys);
    gateway.prepare();
    WsOrders ws(gateway,[](auto){});
    WsHooks hooks;
    ws.receive(subscribe(mock.m),hooks);
    auto ids=seed(gateway,1);
    auto entry=gateway.orders().at(ids[0]);
    sample("order_copy",[&](unsigned i){
        Order o=entry.order;
        o.side=(i%2)?Side::sell:Side::buy;
        asm volatile("" : : "g"(&o) : "memory");
        return o.id.size()+o.id.back()+static_cast<int>(o.side);
    });
    std::array<Quote,64> quotes;
    quotes.fill(fixtures::quote(Venue::okx_spot));
    std::uint64_t sum{};
    auto callback=[&](WsOrders& router,const Quote& q){sum+=router.ready()?q.bid:0;};
#ifdef DT_VIEW_TEST
    struct View {
        void* obj;
        void (*invoke)(void*,WsOrders&,const Quote&);
        void operator()(WsOrders& r,const Quote& q) const {invoke(obj,r,q);}
    } view{&callback,[](void* p,WsOrders& r,const Quote& q){(*static_cast<decltype(callback)*>(p))(r,q);}};
    auto& target=view;
#else
    hooks.quote=callback;
    auto& target=hooks.quote;
#endif
    sample("hook64",[&](unsigned i){
        quotes[i%64].bid+=1;
        deliver(target,ws,quotes);
        return sum;
    });
    auto reply=single_reply(ids[0]);
    auto bad=reply.substr(0,reply.size()-2);
    ws.cancel(ids[0]);
    sample("ack_bad",[&](unsigned){
#ifdef DT_CHECKED
        return int(ws.try_receive(bad,hooks)!=WireStatus::ok);
#else
        try {ws.receive(bad,hooks);} catch(const std::exception&){return 1;}
        return 0;
#endif
    });
    std::string broken(fixtures::okx_frame);
    broken.pop_back();
    sample("quote_bad",[&](unsigned){
#ifdef DT_CHECKED
        Quote q;
        return int(try_quote(mock.m,broken,q)==WireStatus::malformed);
#else
        try {(void)parse_frame(mock.m,broken);} catch(const std::exception&){return 1;}
        return 0;
#endif
    });
#if defined(DT_EXTRA) || defined(DT_ENFORCE)
    DepthBook book(mock.m);
    TradeTape tape(mock.m);
    constexpr auto bad_depth=R"({"arg":{"instId":"BTC-USDT","channel":"books"},"action":"snapshot","data":[{"ts":"1234","seqId":1,"prevSeqId":-1,"bids":[["4","x","0","0"]],"asks":[]}]})";
    constexpr auto bad_print=R"({"arg":{"instId":"BTC-USDT","channel":"trades-all"},"data":[{"instId":"BTC-USDT","tradeId":"42","side":"buy","ts":"1","px":"1","sz":"1e2"}]})";
    auto bad_push=R"({"arg":{"instId":"BTC-USDT","instType":"SPOT","channel":"orders"},"data":[{"instId":"BTC-USDT","clOrdId":")"+ids.front()+R"(","side":"buy","px":"1","sz":"1","state":"filled","accFillSz":"0","uTime":"1"}]})";
    sample("depth_bad",[&](unsigned){
#ifdef DT_CHECKED
        return int(book.try_apply(bad_depth)==BookEvent::malformed);
#else
        try {book.apply(bad_depth);} catch(const std::exception&){return 1;}
        return 0;
#endif
    });
    sample("print_bad",[&](unsigned){
#ifdef DT_CHECKED
        std::span<const Trade> trades;
        return int(tape.try_apply(bad_print,trades)==WireStatus::malformed);
#else
        try {tape.apply(bad_print);} catch(const std::exception&){return 1;}
        return 0;
#endif
    });
    sample("push_bad",[&](unsigned){
#ifdef DT_CHECKED
        return int(ws.try_receive(bad_push,hooks)==WireStatus::malformed);
#else
        try {ws.receive(bad_push,hooks);} catch(const std::exception&){return 1;}
        return 0;
#endif
    });
    if (gateway.orders().at(ids.front()).report.state!=State::live || !gateway.recovery_required())
        std::abort();
#endif
    sample("quote_ok",[&](unsigned){
#ifdef DT_CHECKED
        Quote q;
        if (try_quote(mock.m,fixtures::okx_frame,q)!=WireStatus::ok) std::abort();
        return q.bid;
#else
        return parse_frame(mock.m,fixtures::okx_frame)->bid;
#endif
    });
}
