// A slow oracle with no order index, no price tree and no reusable iterators.
// Rest inside the spread so there is no hidden queue-position assumption.
#include "simulation/replay_workload.hpp"
#include <algorithm>
#include <iostream>
#include <random>

namespace {
using namespace dt;
unsigned step{}, seed{};
#define CHECK(x) do { if (!(x)) throw std::runtime_error("line " + std::to_string(__LINE__) + " " #x); } while (false)
template<class F> void rejected(F f) {
    try { f(); } catch (const std::exception&) { return; }
    throw std::runtime_error("unexpected success");
}
struct Item {
    Order order;
    Fixed filled{};
};
struct Model {
    Market market{Venue::okx_spot};
    DepthBook book{market};
    MatchingEngine sim{market,Rules{unit/100,unit/10,unit/10,100*unit}};
    std::vector<Item> active;
    std::mt19937 rng{seed};
    Side side;
    std::int64_t trade_id{};
    unsigned posts{},cancels{},fills{},gaps{};
    explicit Model(Side direction) : side(direction) { resync(); }

    void resync() {
        sim.on_book(book, book.apply(workload::snapshot(market)));
    }
    Fixed price() {
        return 100*unit + (1+rng()%15)*(unit/100);
    }
    void post() {
        auto s=std::to_string(step);
        Order o{"dt"+std::string(24-s.size(),'0')+s,side,price(),Fixed(1+rng()%7)*(unit/10)};
        sim.post(book,o,step);
        active.push_back({o});
        ++posts;
        if (step%17==0) {
            rejected([&]{sim.post(book,o,step);});
            o.price=100*unit+unit/2;
            rejected([&]{sim.post(book,o,step);});
        }
    }
    void cancel() {
        auto it=active.begin()+rng()%active.size();
        auto& order=it->order;
        auto r=sim.cancel(order.id);
        CHECK(r.state==State::canceled && r.filled==it->filled);
        CHECK(sim.cancel(order.id).filled==it->filled);
        // Reusing a terminal ID stages a new level before the OMS rejects it.
        if (step%11==0) {
            auto retry=order;
            retry.price=100*unit+unit/2;
            rejected([&]{sim.post(book,retry,step);});
        }
        active.erase(it);
        ++cancels;
    }
    void trade() {
        bool buy=side==Side::buy;
        Trade t{++trade_id,step,buy?Side::sell:Side::buy,price(),Fixed(1+rng()%12)*(unit/10)};
        sim.on_trade(t);
        sim.on_trade(t); // duplicate
        std::size_t seen=0;
        for (Fixed left=t.size; left>0 && !active.empty();) {
            auto best=std::min_element(active.begin(),active.end(),[&](const Item& a,const Item& b){
                return buy ? a.order.price>b.order.price : a.order.price<b.order.price;
            });
            const auto& o=best->order;
            if (buy ? o.price<t.price : o.price>t.price) break;
            auto amount=std::min(left,o.size-best->filled);
            CHECK(seen<sim.fills().size());
            const auto& f=sim.fills()[seen++];
            CHECK(f.id==o.id && f.price==o.price && f.size==amount && f.maker && f.timestamp==step);
            ++fills;
            left-=amount;
            best->filled+=amount;
            const auto& report=sim.orders().at(o.id).report;
            CHECK(report.filled==best->filled);
            if (best->filled==o.size) {
                CHECK(report.state==State::filled);
                active.erase(best);
            } else CHECK(report.state==State::partial);
        }
        CHECK(seen==sim.fills().size());
        sim.clear_fills();
    }
    void disconnect() {
        auto gap=workload::head(market,"books")+
            R"("action":"update","data":[{"prevSeqId":9,"seqId":10,"ts":"2","bids":[],"asks":[]}]})";
        bool detected=false;
        try { book.apply(gap); } catch (const SequenceGap&) { detected=true; }
        CHECK(detected && !book.ready());
        sim.disconnect();
        for (const auto& item:active) {
            const auto& r=sim.orders().at(item.order.id).report;
            CHECK(r.state==State::canceled && r.filled==item.filled);
        }
        sim.on_trade({++trade_id,step,side==Side::buy?Side::sell:Side::buy,price(),20*unit});
        CHECK(sim.fills().empty() && sim.orders().active_size()==0);
        active.clear();
        resync();
        ++gaps;
    }
    void run() {
        for (step=1;step<=25000;++step) {
            const auto op=rng()%100;
            if (step%997==0) disconnect();
            else if (active.empty() || op<54) post();
            else if (op<75) cancel();
            else trade();
            CHECK(sim.orders().active_size()==active.size());
            CHECK(sim.orders().size()==posts);
            if (step%127==0) {
                for (const auto& item:active) {
                    const auto& r=sim.orders().at(item.order.id).report;
                    CHECK(r.filled==item.filled && r.state==(item.filled?State::partial:State::live));
                }
            }
        }
        disconnect();
        std::cout<<"MODEL seed="<<seed<<" side="<<(side==Side::buy?"buy":"sell")
                 <<" actions=25000 posted="<<posts<<" cancels="<<cancels<<" fills="<<fills
                 <<" gaps="<<gaps<<'\n';
    }
};

void stable_keys() {
    OrderManager a;
    Order o{"dt000000000000000000000001"};
    CHECK(a.apply(o,{State::accepted,0}));
    const auto* saved=a.find(o.id);
    o.price=unit;
    o.size=3*unit;
    CHECK(a.apply(o,{State::live,0},10));
    auto id=o.id;
    o.id.clear(); // the map key must be independent of the input buffer
    a.reserve(5000,128);
    a.reserve(1,1);
    OrderManager b;
    b=std::move(a);
    CHECK(b.find(id)==saved && b.at(id).order.size==3*unit);
    CHECK(b.apply(saved->order,{State::filled,3*unit},11) && !b.active_size());
}
} // namespace

int main() try {
    stable_keys();
    for (auto value:{42u,70271u}) {
        seed=value;
        for (auto side:{Side::buy,Side::sell}) Model(side).run();
    }
} catch (const std::exception& e) {
    std::cerr<<"seed="<<seed<<" step="<<step<<" "<<e.what()<<'\n';
    return 1;
}
