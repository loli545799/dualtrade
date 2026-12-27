// No sockets, credentials or exchange calls. Compile this driver against the
// previous libtrading.a with DT_OLD_WS for a paired single-frame baseline.
#include "dualtrade/ws_orders.hpp"
#include "fixtures/ws_fixture.hpp"
#include "fixtures/count_allocations.hpp"
#include <deque>

namespace {
using namespace dt;
using namespace ws_fixture;
using namespace std::chrono;
using namespace std::string_literals;
constexpr unsigned width = 20;
constexpr unsigned warmup = 256;

struct Stats {
    std::uint64_t frames{}, bytes{}, updates{}, hash{};
    void emit(std::string_view frame) {
        ++frames;
        bytes += frame.size();
    }
    void consume(std::string_view id, std::uint64_t value) {
        ++updates;
        for (char c: id) hash = hash*31 + c;
        hash = hash*31 + value;
    }
};

template<class Prepare, class Run>
void measure(std::string_view label, unsigned n, unsigned orders, Stats& stats, Prepare prepare, Run run) {
    std::vector<std::int64_t> ns(n);
    Count hot;
    for (unsigned i=1; i<=warmup+n; ++i) {
        prepare(i);
        if (i<=warmup) {
            if (i>warmup/2) count(hot,run);
            else run();
            if (i==warmup) stats={};
            continue;
        }
        const auto begin=Clock::now();
        run();
        ns[i-warmup-1]=duration_cast<nanoseconds>(Clock::now()-begin).count();
    }
    std::sort(ns.begin(),ns.end());
    std::cout << "WS " << label << " samples=" << n << " orders=" << orders
              << " frames=" << stats.frames << " bytes=" << stats.bytes
              << " updates=" << stats.updates << " hash=" << stats.hash
              << " alloc_samples=" << warmup/2 << " calls=" << hot.calls << " allocated=" << hot.bytes
              << " p50_ns=" << ns[n/2] << " p99_ns=" << ns[(n*99-1)/100] << '\n';
    if (stats.updates!=std::uint64_t(n)*orders) throw std::runtime_error("lost events");
#ifndef DT_OLD_WS
    if (hot.calls) throw std::runtime_error("unexpected WS hot path allocation");
#endif
}

void place_encode(unsigned n) {
    Market market(Venue::okx_swap);
    auto rules=fixtures::filters(market.venue);
    rules.inst_id_code=2021032601102993;
    Order order{fixtures::id,Side::sell,decimal("46813.12345678"),decimal("0.01"),true};
    Stats stats;
#ifndef DT_OLD_WS
    WsOrderCodec codec(market,rules);
    WsFrame frame;
#endif
    std::int64_t ms{};
    measure("encode",n,1,stats,[&](unsigned i){ms=fixtures::stamp+i;},[&]{
#ifdef DT_OLD_WS
        const auto msg=encode_ws_order(market,rules,Action::place,order,ms);
        stats.emit(msg);
#else
        codec.encode(frame,Action::place,order,ms);
        stats.emit({frame.data(),frame.size()});
#endif
        stats.consume(order.id,stats.bytes);
    });
}

#ifndef DT_OLD_WS
void stamp_test() {
    WsWriteQueue writes(2);
    LatencyLog log(8);
    Count hot;
    count(hot,[&]{
        for (unsigned i=0;i<512;++i) {
            auto decision=Clock::now();
            writes.push([](WsFrame& frame){frame="ping";});
            writes.push([](WsFrame& frame){frame="order";});
            writes.tag_last({&log,{decision,decision,decision}});
            writes.initiated();
            writes.complete(Clock::now());
            if (log.count()!=i) std::abort();
            writes.initiated();
            writes.complete(Clock::now());
        }
    });
    if (hot.calls || log.count()!=512) throw std::runtime_error("write stamp allocation or loss");
    std::cout<<"WRITE_STAMPS samples="<<log.count()<<" calls="<<hot.calls<<"\n";
}
#endif

void exercise(unsigned n, bool batch) {
    Mock mock;
    Gateway g({mock.m,mock}, fixtures::keys);
    g.prepare();
    auto keys=seed(g,width);
    std::vector<std::string_view> ids(keys.begin(),keys.end());
    Stats stats;
#ifdef DT_OLD_WS
    std::deque<std::string> writes;
    WsOrders ws(g,[&](std::string frame){writes.push_back(std::move(frame));});
#else
    WsWriteQueue writes;
    WsOrders ws(g,writes,[](bool){});
#endif
    WsHooks hooks;
    hooks.ack=[&](auto&,const WsAck& ack){stats.consume(ack.id,ack.out_us-ack.in_us);};
    hooks.order=[&](auto&,const ManagedOrder& entry){stats.consume(entry.order.id,entry.report.filled);};
    ws.receive(subscribe(mock.m),hooks);
    std::vector<std::string> responses;
    for (auto& key:keys) responses.push_back(single_reply(key));
    auto reply=batch_reply("b1",ids);
    auto offset=reply.find("b1")+1;
    auto digits=std::size_t{1};
    measure(batch?"batch":"single",n,width,stats,[&](unsigned i){
        if (batch) {
            auto id=std::to_string(i);
            reply.replace(offset,digits,id);
            digits=id.size();
        }
    },[&]{
#ifndef DT_OLD_WS
        if (batch) ws.cancel_batch(ids);
        else
#endif
        for (auto& key:keys) ws.cancel(key);
        while (!writes.empty()) {
            stats.emit(writes.front());
#ifdef DT_OLD_WS
            writes.pop_front();
#else
            writes.pop();
#endif
        }
        if (batch) ws.receive(reply,hooks);
        else for (const auto& ack:responses) ws.receive(ack,hooks);
    });
    if (ws.outstanding() || stats.frames!=std::uint64_t(n)*(batch?1:width))
        throw std::runtime_error("missing frames or responses");
    if (batch) return;
    auto push=R"({"arg":{"channel":"orders","instId":"BTC-USDT","instType":"SPOT"},"data":[{"instId":"BTC-USDT","clOrdId":")"s
        + keys[0] + R"(","side":"buy","sz":"1","px":"1","state":"partially_filled","accFillSz":"0.00000000","uTime":"1700000000000"}]})";
    offset=push.find("0.00000000")+2;
    measure("push",n,1,stats,[&](unsigned i){
        push.replace(offset,8,std::to_string(unit+i),1,8);
    },[&]{ws.receive(push,hooks);});
}
} // namespace

int main(int argc, char**) try {
    const unsigned n=argc>1?512:10000;
    Count control;
    count(control,[]{auto* p=::operator new(128); ::operator delete(p);});
    if (control.calls!=1 || control.bytes!=128) throw std::runtime_error("allocation counter failed");
    place_encode(n*10);
    exercise(n,false);
#ifndef DT_OLD_WS
    stamp_test();
    exercise(n,true);
#endif
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
