#include "../../strategies/sample.hpp"
#include "simulation/shadow_port.hpp"
#include "fixtures/fixtures.hpp"
#include "fixtures/count_allocations.hpp"
using namespace dt;
using namespace dt::strategy;
static_assert(Strategy<Sample> && !Books<Sample> && !Trades<Sample> && Warmable<Sample>);
int main() {
    bool visited=false;
    auto visit=[&]<class S>{visited=std::same_as<S,Sample>;};
    if (!StrategyRegistry<Sample>::visit("sample",visit) || !visited ||
        StrategyRegistry<Sample>::visit("absent",visit)) return 1;
    Market m(Venue::okx_spot);
    auto r=fixtures::filters(m.venue);
    r.inst_id_code=11;
    DepthBook b(m);
    PositionBook pos;
    ShadowPort port(m,r);
    Sample sample({});
    Time timer{};
    Intents intents;
    auto q=fixtures::quote(m.venue);
    Context c(q.received,r,q,b,pos,{},TradingStatus{Block::none},intents,timer);
    for (unsigned i=0;i<16;++i) if (!c.cancel(i)) return 2;
    if (c.cancel(42) || intents.values().size()!=16) return 3;
    Count alloc;
    count(alloc,[&] {
        intents.clear();
        sample.on_quote(c,q);
        auto order=materialize(intents.values().front().child);
        auto expected=sample_order(m,r,q,ClientId(placeholder));
        if (order.price!=expected.price || order.size!=expected.size ||
            port.place(order,q)!=Block::none || port.bytes().empty()) std::abort();
    });
    return alloc.calls!=0;
}
