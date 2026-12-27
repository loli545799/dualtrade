#include "dualtrade/ws_orders.hpp"
#include "dualtrade/position.hpp"
#include "fixtures/fixtures.hpp"
#include "fixtures/count_allocations.hpp"
using namespace dt;
#define CHECK(x) do {if (!(x)) throw std::runtime_error(#x);} while (false)
int main() {
    Market m(Venue::okx_spot);
    Rules r{unit,unit,unit,10*unit};
    r.inst_id_code=7;
    Quote q{99*unit,100*unit,unit,unit,1,Clock::now()};
    Order o{fixtures::id,Side::buy,100*unit,2*unit};
    for (auto type:{OrderType::post_only,OrderType::limit,OrderType::ioc,OrderType::fok}) {
        o.type=type;
        CHECK(bool(order_error(m,o,r,q,q.received))==(type==OrderType::post_only));
        o.price=96*unit;
        CHECK(order_error(m,o,r,q,q.received));
        o.price=100*unit;
        auto tail=R"(,"tdMode":"cash","side":"buy","ordType":")"+std::string(name(type))+R"(","px":"100","sz":"2"})";
        CHECK(encode_ws_order(m,r,Action::place,o,1000)==R"({"id":"p)"+fixtures::id+
              R"(","op":"order","expTime":"2500","args":[{"instIdCode":7,"clOrdId":")"+fixtures::id+'"'+tail+"]}");
        CHECK(sign(m,fixtures::keys,Action::place,o,fixtures::stamp).body==
              R"({"instId":"BTC-USDT","clOrdId":")"+fixtures::id+'"'+tail);
    }
    OrderManager oms;
    oms.reserve(2,1);
    o.type=OrderType::limit;
    o.parent=55;
    oms.submit(o);
    auto frame=R"({"arg":{"channel":"orders","instId":"BTC-USDT","instType":"SPOT"},"data":[{"instId":"BTC-USDT","clOrdId":")"+
        fixtures::id+R"(","side":"buy","state":"partially_filled","px":"100","sz":"2","accFillSz":"1","ordId":"88","ordType":"limit","avgPx":"99","fillPx":"99","fillSz":"1","fillTime":"10","tradeId":"9","fee":"-0.001","feeCcy":"USDT","uTime":"12"}]})";
    unsigned applied=0;
    OnOrder notify=[&](const auto&){++applied;};
    Count allocations;
    count(allocations,[&] {
        for (int i=0;i<2;++i) CHECK(apply_order_frame(m,oms,frame,notify)==OrderEvent::update);
        const auto& entry=oms.at(o.id);
        const auto& a=entry.report;
        CHECK(applied==1 && entry.order.parent==55 && a.trade_id=="9" && a.exchange_id=="88" &&
              a.fill_time==10 && a.fee==-100000 && a.fee_ccy=="USDT");
        auto conflict=o;
        conflict.side=Side::sell;
        CHECK(!oms.try_apply(conflict,a,13));
        auto d=execution_delta({},a);
        CHECK(d && !d->derived && !execution_delta(a,a));
        PositionBook p;
        CHECK(p.apply(Side::buy,*d,unit) && p.net==unit && p.average==99*unit);
        Report b{State::filled,2*unit,995*unit/10,101*unit,unit/2,-200000};
        d=execution_delta(a,b);
        CHECK(d && d->derived && d->price==100*unit && d->fee==-100000);
        CHECK(p.apply(Side::sell,*d,unit) && !p.net && p.realized==unit && p.quote_fees==-200000);
        CHECK(!oms.apply(o,b,11) && oms.apply(o,b,13) && !oms.apply(o,b,14));
    });
    CHECK(!allocations.calls);
}
