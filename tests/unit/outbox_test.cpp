#include "dualtrade/ws_orders.hpp"
#include "fixtures/ws_fixture.hpp"
#include "fixtures/count_allocations.hpp"
#include <thread>
using namespace dt;
using namespace std::chrono_literals;
#define CHECK(x) do {if (!(x)) std::abort();} while(false)
namespace {
Order order(int n) {
    auto id=fixtures::id;
    id.back()='0'+n;
    return {id,Side::buy,46813*unit,10000};
}
void router(unsigned mode) {
    ws_fixture::Mock api;
    Gateway gateway({api.m,api},fixtures::keys);
    auto rules=gateway.prepare();
    gateway.orders().reserve(4,4);
    Tokens places,cancels;
    WsWriteQueue writes;
    WsOrders ws(gateway,writes,[](bool){});
    WriteTrace stats;
    ws.trace(stats);
    ws.schedule(places,cancels);
    ws.receive(ws_fixture::subscribe(api.m),{});
    auto a=order(1),b=order(2);
    auto submit=[&](const Order& o) {
        auto q=fixtures::quote(api.m.venue);
        q.exchange_ms=now_ms();
        CHECK(ws.stage(Action::place,o,q));
    };
    submit(a);
    std::this_thread::sleep_for(205ms);
    submit(b);
    Count alloc;
    count(alloc,[&]{
        ws.pump();
        ws.initiated();
        ws.completed(Clock::now());
    });
    CHECK(stats.size==2 && stats.first==2 && stats.rows[0].id==a.id && stats.rows[1].id==b.id);
    for (unsigned i=0;i<2;++i) {
        auto row=stats.rows[i];
        CHECK(row.position==i+1 && row.queued<=row.initiated && row.initiated<=row.completed);
    }
    CHECK(!alloc.calls && ws.waiting()==0 && ws.outstanding()==2);
    auto wire=boost::json::parse(writes.front());
    CHECK(wire.at("op")=="batch-orders" && wire.at("args").as_array().size()==2);
    auto first=std::string(a.id),second=std::string(b.id);
    auto code=mode==1 ? "2" : "0";
    auto reply=std::string(R"({"id":"b1","op":"batch-orders","code":")")+code+R"(","data":[)"+
        ws_fixture::row(second,mode==1 ? "51008" : "0")+","+ws_fixture::row(mode==2 ? second : first)+"]}";
    bool error=false;
    try {ws.receive(reply,{});} catch (const ApiError&) {error=true;}
    CHECK(error==bool(mode) && gateway.recovery_required()==bool(mode));
    auto& oms=gateway.orders();
    CHECK(oms.at(a.id).report.state==(mode==2 ? State::unknown : State::accepted));
    CHECK(oms.at(b.id).report.state==(mode==2 ? State::unknown : mode ? State::rejected : State::accepted));
    CHECK(ws.outstanding()==(mode==2 ? 2 : 0));
    if (mode==1) CHECK(ws.failed==1 && ws.failures[0].id==b.id && ws.failures[0].code==51008);
    WsOrderCodec codec(api.m,rules);
    Outbox box;
    WsFrame frame;
    auto now=Clock::now();
    CHECK(box.push(Action::place,a,now,2000) && box.push(Action::place,b,now,3000));
    CHECK(codec.placements(frame,"p1",box.next()));
    auto arg=[](auto key) {
        return R"({"instIdCode":3,"clOrdId":")"+key+R"(","tdMode":"cash","side":"buy","ordType":"post_only","px":"46813","sz":"0.0001"})";
    };
    CHECK(std::string(frame)==R"({"id":"p1","op":"batch-orders","expTime":"2000","args":[)"+arg(first)+","+arg(second)+"]}");
    CHECK(box.push(Action::cancel,order(3),now,0) && box.front().action==Action::cancel);
    box.pop(1);
    CHECK(box.push(Action::cancel,a,now,0) && box.next().size()==1 && box.front().order.id==a.id);
}
}
int main() {
    {
        ws_fixture::Mock api;
        Gateway g({api.m,api},fixtures::keys);
        g.prepare();
        Tokens place,cancel;
        RunStop stop{};
        WsWriteQueue writes;
        WsOrders ws(g,writes,[](bool){std::abort();});
        ws.schedule(place,cancel,&stop);
        ws.receive(ws_fixture::subscribe(api.m),{});
        auto q=fixtures::quote(api.m.venue);
        q.exchange_ms=now_ms();
        auto o=order(1);
        CHECK(ws.stage(Action::place,o,q));
        stop.pause();
        ws.pump();
        CHECK(!ws.waiting() && writes.empty() && g.orders().at(o.id).report.state==State::rejected);
    }
    {
        ws_fixture::Mock api;
        Gateway owner({api.m,api},fixtures::keys);
        owner.prepare();
        ws_fixture::seed(owner,1);
        Gateway helper({api.m,api},fixtures::keys);
        CHECK(!owner.refresh_from(helper));
        helper.prepare();
        CHECK(owner.refresh_from(helper) && owner.orders().active_size()==1);
        CHECK(!owner.refresh_from(helper));
        auto other=fixtures::keys;
        other.key+="x";
        Gateway stranger({api.m,api},other);
        stranger.prepare();
        CHECK(!owner.refresh_from(stranger));
        ++api.instrument;
        helper.prepare();
        CHECK(!owner.refresh_from(helper));
    }
    Tokens bucket;
    auto now=Clock::now();
    CHECK(bucket.take(20,now) && bucket.take(20,now) && bucket.take(20,now));
    CHECK(!bucket.take(1,now+2s) && !bucket.take(1,now+2010ms-1ns));
    CHECK(bucket.take(1,now+2010ms));
    for (unsigned i=0;i<3;++i) router(i);
}
