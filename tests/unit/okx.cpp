#include "dualtrade/matching.hpp"
#include "dualtrade/gateway.hpp"
#include "fixtures/fixtures.hpp"
#include <boost/json.hpp>
#include <iostream>
#include <limits>

namespace {
using namespace dt;
using namespace std::string_literals;
namespace json = boost::json;
const Market spot(Venue::okx_spot);
const Market swap_market(Venue::okx_swap);
const Rules limits{unit, unit, unit, 200 * unit};
int checks{};
#define CHECK(x) do { ++checks; if (!(x)) throw std::runtime_error(std::string("line ") + std::to_string(__LINE__) + " " #x); } while(false)
template<typename F> void rejects(F f) {
    try { f(); } catch (const std::exception&) { ++checks; return; }
    throw std::runtime_error("expected rejection");
}
std::string frame(int prev, int next, std::string bids, std::string asks, std::string inst = "BTC-USDT") {
    return R"({"arg":{"channel":"books","instId":")" + inst + R"("},"action":")"
        + (prev == -1 ? "snapshot" : "update") + R"(","data":[{"prevSeqId":)" + std::to_string(prev)
        + R"(,"seqId":)" + std::to_string(next) + R"(,"ts":"1000","bids":)" + bids + R"(,"asks":)" + asks + "}]}";
}
const auto snap = frame(-1, 10, R"([["98","2","0","2"],["99","3","0","2"]])",
                                R"([["102","2","0","1"],["101","2","0","1"]])");

Order order(Side side, int price, int size) { return {new_id(), side, price * unit, size * unit}; }

void book_test() {
    DepthBook book(spot);
    rejects([&]{ book.top(); });
    CHECK(book.apply(snap) == BookEvent::snapshot);
    CHECK(book.top().bid == 99 * unit && book.top().ask == 101 * unit);
    CHECK(book.levels(Side::buy)[0].orders == 2 && book.levels(Side::sell).size() == 2);
    CHECK(book.apply(frame(10,15,R"([["99","0","0","0"],["98","1","0","1"]])",
                               R"([["100","2","0","2"]])")) == BookEvent::change);
    CHECK(book.top().bid == 98 * unit && book.top().bid_size == unit && book.top().ask == 100 * unit);
    CHECK(book.apply(frame(15,15,"[]","[]")) == BookEvent::heartbeat);
    CHECK(book.apply(frame(15,3,"[]",R"([["102","0","0","0"]])")) == BookEvent::change);
    CHECK(book.sequence() == 3);
    bool gap = false;
    try { book.apply(frame(4,8,"[]","[]")); } catch (const SequenceGap&) { gap = true; }
    CHECK(gap && !book.ready() && book.levels(Side::buy).empty());
    rejects([&]{ book.apply(frame(3,9,"[]","[]")); });
    book.apply(snap);
    rejects([&]{ book.apply(frame(10,11,R"([["111","1","0","1"]])","[]")); });
    CHECK(!book.ready());
    book.apply(snap);
    rejects([&]{ book.apply(frame(10,11,"[]","[]","BTC-USDT-SWAP")); });
    rejects([&]{ book.apply(frame(-1,1,R"([["1","3","0","1"],["1","5","0","2"]])","[]")); });
    rejects([&]{ book.apply("{broken"); });
    CHECK(!book.ready());
    std::string bids = "[";
    for (int i=0; i<400; ++i) {
        if (i) bids += ',';
        bids += "[\"" + std::to_string(999-i) + "\",\"1\",\"0\",\"1\"]";
    }
    bids += ']';
    book.apply(frame(-1,0,bids,R"([["2000","1","0","1"]])"));
    book.apply(frame(0,1,R"([["1000","1","0","1"],["999","0","0","0"]])","[]"));
    CHECK(book.levels(Side::buy).size() == 400 && book.size_at(Side::buy,600*unit) == unit);
    book.apply(frame(1,2,R"([["999","2","0","1"]])","[]"));
    CHECK(book.levels(Side::buy).size() == 400 && book.size_at(Side::buy,600*unit) == 0);
}

void identity_and_gap() {
    DepthBook b(spot);
    MatchingEngine sim(spot,limits);
    sim.on_book(b,b.apply(snap));
    auto o=order(Side::buy,99,2);
    sim.post(b,o,1000);
    Trade t{1,1001,Side::sell,99*unit,4*unit,swap_market.key()};
    rejects([&]{sim.on_trade(t);});
    t.source=spot.key();
    sim.on_trade(t);
    CHECK(sim.orders().at(o.id).report.filled==unit);
    // Venue sequence returns to 10, while the consumer skipped revision 2.
    b.apply(frame(10,11,"[]","[]"));
    b.apply(frame(11,10,"[]","[]"));
    rejects([&]{sim.post(b,order(Side::buy,99,1),1002);});
    rejects([&]{sim.on_book(b,BookEvent::change);});
    CHECK(!sim.orders().active_size() && sim.orders().at(o.id).report.state==State::canceled);
    CHECK(sim.orders().at(o.id).report.filled==unit);
    sim.on_book(b,b.apply(snap));
    auto another=order(Side::buy,99,1);
    sim.post(b,another,1002);
    b.apply(snap);
    rejects([&]{sim.on_book(b,BookEvent::change);});
    CHECK(!sim.orders().active_size());
    sim.disconnect();
}

void tape_test() {
    TradeTape tape(spot);
    const auto batch = R"({"arg":{"instId":"BTC-USDT","channel":"trades-all"},"data":[
        {"instId":"BTC-USDT","side":"buy","ts":"123","tradeId":"5","px":"99","sz":"2"},
        {"instId":"BTC-USDT","side":"sell","ts":"123","tradeId":"4","px":"98","sz":"1"},
        {"instId":"BTC-USDT","side":"buy","ts":"123","tradeId":"5","px":"99","sz":"2"}]})";
    auto trades = tape.apply(batch);
    CHECK(trades.size()==2 && trades[0].id==4 && trades[1].id==5);
    CHECK(trades[0].taker==Side::sell && trades[1].price==99*unit);
    CHECK(tape.apply(batch).empty());
    auto conflict=std::string(batch);
    conflict.replace(conflict.rfind("99"),2,"98");
    TradeTape fresh(spot);
    rejects([&]{fresh.apply(conflict);});
    CHECK(fresh.apply(batch).size()==2);
    rejects([&]{ TradeTape(swap_market).apply(batch); });
    rejects([&]{ tape.apply(R"({"event":"error"})"); });
}

void maker_test() {
    // Synthetic prices around 10 allow several orders below the demo cap.
    DepthBook b(spot);
    MatchingEngine sim(spot, limits, {10,20});
    b.apply(frame(-1,1,R"([["10","2","0","1"]])",R"([["12","3","0","1"]])"));
    sim.on_book(b,BookEvent::snapshot);
    auto a=order(Side::buy,10,3), c=order(Side::buy,10,2);
    sim.post(b,a,1001);
    sim.post(b,c,1001);
    rejects([&]{sim.post(b,a,1001);});
    sim.on_trade({1,999,Side::sell,10*unit,5*unit});
    sim.on_trade({2,1001,Side::sell,10*unit,2*unit});
    CHECK(sim.fills().empty());
    sim.on_trade({3,1002,Side::sell,10*unit,unit});
    sim.on_trade({3,1002,Side::sell,10*unit,unit});
    CHECK(sim.orders().at(a.id).report.filled==unit && sim.orders().at(c.id).report.filled==0);
    sim.on_trade({4,1002,Side::sell,10*unit,3*unit});
    CHECK(sim.orders().at(a.id).report.state==State::filled && sim.orders().at(c.id).report.filled==unit);
    CHECK(sim.fills().size()==3 && sim.fills()[0].id==a.id && sim.fills()[2].id==c.id);
    CHECK(sim.fills()[0].fee_usdt==decimal("0.01"));
    CHECK(sim.cancel(c.id).filled==unit && sim.cancel(c.id).state==State::canceled);
    sim.on_trade({5,1002,Side::sell,10*unit,5*unit});
    CHECK(sim.fills().size()==3 && sim.orders().active().empty());
    auto d=order(Side::sell,12,2), e=order(Side::sell,12,2);
    sim.post(b,d,1003);
    sim.post(b,e,1003);
    sim.cancel(d.id);
    sim.on_trade({6,1004,Side::buy,12*unit,3*unit});
    CHECK(sim.orders().at(e.id).report.filled==0);
    sim.on_trade({7,1004,Side::buy,12*unit,unit});
    CHECK(sim.orders().at(e.id).report.state==State::partial);
    sim.disconnect();
    CHECK(sim.orders().at(e.id).report.state==State::canceled);
    rejects([&]{sim.post(b,order(Side::buy,10,1),1005);});
}

void priority_test() {
    DepthBook b(spot);
    MatchingEngine sim(spot, limits);
    sim.on_book(b,b.apply(snap));
    auto low=order(Side::buy,98,2), high=order(Side::buy,100,2);
    sim.post(b,low,1000);
    sim.post(b,high,1000);
    sim.on_trade({1,1001,Side::sell,97*unit,3*unit});
    CHECK(sim.fills().size()==2 && sim.fills()[0].id==high.id && sim.fills()[1].id==low.id);
    CHECK(sim.fills()[0].price==100*unit && sim.fills()[1].size==unit);
    CHECK(sim.orders().at(low.id).report.state==State::partial);
    auto other=order(Side::buy,99,1);
    sim.post(b,other,1001);
    sim.on_book(b,b.apply(frame(10,11,R"([["99","1","0","1"]])","[]")));
    CHECK(sim.orders().at(other.id).report.state==State::live);
    sim.on_trade({2,1002,Side::sell,99*unit,2*unit});
    CHECK(sim.orders().at(other.id).report.state==State::filled);
    sim.on_book(b,b.apply(snap));
    CHECK(sim.orders().at(low.id).report.state==State::canceled);
}

void sweep_test() {
    DepthBook book(spot);
    MatchingEngine sim(spot, limits, {10,20});
    sim.on_book(book,book.apply(snap));
    auto a=order(Side::buy,102,2);
    CHECK(sim.ioc(book,a).state==State::filled);
    CHECK(sim.fills().size()==1 && sim.fills()[0].fee_usdt==decimal("0.404"));
    sim.on_book(book,book.apply(frame(10,11,R"([["99","4","0","1"]])","[]")));
    auto b=order(Side::buy,101,2);
    CHECK(sim.ioc(book,b).state==State::canceled);
    CHECK(sim.orders().at(b.id).report.filled==0);
    sim.on_book(book,book.apply(frame(11,12,"[]",R"([["101","3","0","1"]])")));
    CHECK(sim.ioc(book,order(Side::buy,102,2)).state==State::filled);
    CHECK(sim.fills().size()==3 && sim.fills()[1].price==101*unit && sim.fills()[2].price==102*unit);
    auto last=sim.ioc(book,order(Side::buy,102,2));
    CHECK(last.state==State::canceled && last.filled==unit);
    CHECK(sim.ioc(book,order(Side::sell,99,2)).state==State::filled);
    rejects([&]{ sim.ioc(book,a); });
    rejects([&]{sim.post(book,order(Side::sell,99,1),1001);});

    DepthBook perp(swap_market);
    auto contracts=limits;
    contracts.contract=decimal("0.01");
    MatchingEngine derivatives(swap_market,contracts,{0,10});
    derivatives.on_book(perp,perp.apply(frame(-1,1,R"([["98","2","0","1"]])",
                                                R"([["100","10","0","1"]])",swap_market.symbol)));
    CHECK(derivatives.ioc(perp,order(Side::buy,100,10)).state==State::filled);
    CHECK(derivatives.fills().front().fee_usdt==decimal("0.01"));
}

void delayed_print_test() {
    DepthBook book(spot);
    MatchingEngine sim(spot,limits);
    sim.on_book(book,book.apply(snap));
    auto o=order(Side::buy,99,1);
    sim.post(book,o,1000);
    sim.on_book(book,book.apply(frame(10,11,R"([["99","0","0","0"]])","[]")));
    sim.on_trade({1,1000,Side::sell,99*unit,3*unit});
    CHECK(sim.fills().empty());
    sim.on_trade({2,1001,Side::sell,99*unit,unit});
    CHECK(sim.orders().at(o.id).report.state==State::filled);
}

void manager_test() {
    auto login=json::parse(okx_ws_login(fixtures::keys,fixtures::stamp));
    CHECK(login.at("args").at(0).at("sign").as_string()=="LEbbZyEpj1Mhn6w9wmbKk4izxua1giI74gXDtkHkVK8=");
    CHECK(login_ok(R"({"event":"login","code":"0"})"));
    CHECK(!login_ok(R"({"event":"error","code":"60005"})"));
    OrderManager manager;
    auto o=order(Side::buy,10,5);
    manager.submit(o);
    rejects([&]{manager.submit(o);});
    CHECK(manager.apply(o,{State::accepted}));
    CHECK(manager.apply(o,{State::live},10));
    CHECK(!manager.apply(o,{State::accepted}));
    CHECK(manager.apply(o,{State::partial,unit},11));
    CHECK(!manager.apply(o,{State::partial,2*unit},9));
    CHECK(!manager.apply(o,{State::live},12));
    CHECK(!manager.apply(o,{State::partial,unit},11));
    rejects([&]{manager.apply(o,{State::filled,4*unit},12);});
    rejects([&]{manager.apply(o,{State::partial,6*unit},12);});
    auto wrong=o;
    wrong.price++;
    rejects([&]{manager.apply(wrong,{State::live});});
    CHECK(manager.apply(o,{State::canceled,2*unit},13));
    CHECK(!manager.apply(o,{State::live},15) && manager.active().empty());
    CHECK(manager.at(o.id).report.filled==2*unit);
    int reports=0;
    auto cb=[&](auto&){ ++reports; };
    const std::string arg=R"("arg":{"channel":"orders","instType":"SPOT","instId":"BTC-USDT"})";
    const auto row=[&](std::string id, std::string state, std::string qty) {
        return R"({"instId":"BTC-USDT","clOrdId":")"+id+R"(","side":"buy","px":"95","sz":"2","uTime":"2000","state":")"
            +state+R"(","accFillSz":")"+qty+R"("})";
    };
    CHECK(apply_order_frame(spot,manager,R"({"event":"subscribe",)"+arg+"}",cb)==OrderEvent::subscribe);
    CHECK(apply_order_frame(spot,manager,R"({"event":"channel-conn-count","channel":"orders"})",cb)==OrderEvent::notice);
    rejects([&]{apply_order_frame(spot,manager,R"({"event":"channel-conn-count-error","channel":"orders"})",cb);});
    const auto id=new_id();
    Reply pending{200,R"({"code":"0","data":[)"+row(id,"live","0")+","+row("other","live","0")+"]}"};
    apply_pending(spot,manager,pending,cb);
    CHECK(reports==1 && manager.active().size()==1);
    auto msg="{"+arg+R"(,"data":[)"+row(id,"partially_filled","1")+","+row(id,"filled","2")+"]}";
    apply_order_frame(spot,manager,msg,cb);
    CHECK(reports==3 && manager.at(id).report.state==State::filled && manager.active().empty());
    apply_order_frame(spot,manager,msg,cb);
    CHECK(reports==3);
    rejects([&]{apply_order_frame(swap_market,manager,msg,cb);});
    rejects([&]{apply_pending(spot,manager,{429,"{}"},cb);});
}

} // namespace
int main() try {
    book_test();
    tape_test();
    identity_and_gap();
    maker_test();
    priority_test();
    sweep_test();
    delayed_print_test();
    manager_test();
    std::cout << "PASS " << checks << " OKX checks\n";
} catch (const std::exception& e) {
    std::cerr << "FAIL " << e.what() << '\n';
    return 1;
}
