#include <dualtrade/risk/checks.hpp>
#include "dualtrade/exchange.hpp"
#include "dualtrade/strategy.hpp"
#include "fixtures/count_allocations.hpp"

using namespace dt;
using namespace std::chrono_literals;
#define CHECK(x) do {if (!(x)) std::abort();} while(false)

// Deliberately reuse a built-in venue ID. The registered capabilities and
// quote currency must govern validation even when that ID matches.
struct LocalSpot {
    static constexpr ExchangeTraits traits{
        Venue::okx_spot,"local","local","local","",false,false,"local",
        {},{},false,{},ExchangeId::custom,OrderSupport::post_only,"EUR"};
    static std::string symbol(std::string_view base,const ExchangeTraits&) {return std::string(base)+"EUR";}
    static std::string path(const Market&,Endpoint) {return {};}
    static std::int64_t time(std::string_view) {return 0;}
    static Rules rules(const Market&,std::string_view) {return {};}
    static Quote quote(const Market&,std::string_view) {return {};}
    static std::optional<Quote> frame(const Market&,std::string_view) {return {};}
};

static void rejection_order(const Market& spot,const Market& other) {
    const auto now=Clock::time_point{}+10s;
    Quote q{100*unit,101*unit,unit,unit,1,now-safety::stale-1ns,0,other.key()};
    Order o{"bad",static_cast<Side>(42),104*unit+1,3*unit+1,true};
    o.type=OrderType::ioc;
    Rules r{};
    auto expect=[&](std::string_view reason) {
        auto error=order_error(spot,o,r,q,now);
        CHECK(error && error==reason);
    };
    expect("invalid dualtrade client ID");
    o.id=strategy::placeholder;
    expect("unsupported order type");
    o.type=OrderType::post_only;
    expect("quote instrument mismatch");
    q.source=spot.key();
    expect("invalid side");
    o.side=Side::buy;
    expect("reduce-only is for perpetuals");
    o.reduce_only=false;
    expect("missing rules");
    r={unit,unit,unit,4*unit};
    expect("invalid or stale quote");
    q.received=now+1ns;
    expect("invalid or stale quote");
    q.received=now-safety::stale;
    expect("price outside tick or range");
    o.price=104*unit;
    expect("invalid size or step");
    o.size=3*unit;
    expect("post-only would cross");
    o.price=96*unit;
    CHECK(!risk::market_error(spot,o,r,q,now));
    expect("price deviation exceeds 3%");
    o.price=97*unit;
    expect("above demo notional cap");
    o.size=unit;
    r.max_notional=96*unit;
    expect("above demo notional cap");
    r.max_notional=0;
    r.min_notional=98*unit;
    expect("below minimum notional");
    r.min_notional=97*unit;
    CHECK(!order_error(spot,o,r,q,now));
}

static void limits(const Market& spot,const Market& swap) {
    Rules r{1,1,1,INT64_MAX};
    Order o{strategy::placeholder,Side::buy,100*unit,5*unit/2};
    CHECK(!risk::limit_error(o,r,o.price));
    CHECK(risk::parent_within_limits(o.price,o.size,r.contract,o.price));
    ++o.size;
    CHECK(risk::limit_error(o,r,o.price));
    CHECK(!risk::parent_within_limits(o.price,o.size,r.contract,o.price));
    CHECK(!risk::parent_within_limits(INT64_MAX,INT64_MAX,INT64_MAX,INT64_MAX));
    for (Fixed invalid : {Fixed{0}, Fixed{-1}, Fixed{INT64_MIN}}) {
        CHECK(!risk::parent_within_limits(invalid,unit,unit,unit));
        CHECK(!risk::parent_within_limits(unit,invalid,unit,unit));
        CHECK(!risk::parent_within_limits(unit,unit,invalid,unit));
        CHECK(!risk::parent_within_limits(unit,unit,unit,invalid));
        Order child{strategy::placeholder,Side::buy,unit,unit};
        CHECK(risk::limit_error(child,r,invalid));
        auto rules=r;
        rules.contract=invalid;
        CHECK(risk::limit_error(child,rules,unit));
        child.size=invalid;
        CHECK(risk::limit_error(child,r,unit));
        child.size=unit;
        child.price=invalid;
        CHECK(risk::limit_error(child,r,unit));
    }
    auto negative_cap=r;
    negative_cap.max_notional=-1;
    CHECK(risk::limit_error({strategy::placeholder,Side::buy,unit,unit},negative_cap,unit));

    // The ask values the buy. Count only unfilled same-side quantity,
    // including orders with unknown status.
    Quote q{99*unit,100*unit};
    o.price=q.bid;
    o.size=unit;
    const risk::AccountExposure wallet(spot,unit),position(swap,unit);
    strategy::WorkingOrder pending[]{
        {1,0,{Side::buy,q.bid,unit,OrderType::post_only},unit/2,State::partial},
        {2,0,{Side::buy,q.bid,unit,OrderType::post_only},0,State::unknown},
        {3,0,{Side::sell,q.ask,unit,OrderType::post_only},0,State::live}};
    const std::span<const strategy::WorkingOrder> working{pending};
    CHECK(wallet.allows(o,r,q,unit,working));
    CHECK(!wallet.allows(o,r,q,unit+1,working));
    CHECK(!position.allows(o,r,q,unit,working));
    r.contract=unit/2;
    CHECK(position.allows(o,r,q,unit,working));
    r.contract=INT64_MAX;
    o.size=o.price=INT64_MAX;
    CHECK(!position.allows(o,r,q,INT64_MAX,working));
    CHECK(risk::limit_error(o,r,o.price));
}

int main() {
    const auto spot=ExchangeRegistry<LocalSpot>::make("local");
    const Market swap(Venue::okx_swap);
    Count allocations;
    count(allocations,[&] {
        rejection_order(spot,swap);
        limits(spot,swap);
        PositionBook p;
        const ExecutionDelta d{unit,100*unit,-1};
        CHECK(!p.apply_fill(swap,Side::buy,d,unit,swap.base));
        CHECK(!p.apply_fill(spot,Side::buy,d,unit,"USDT"));
        CHECK(!p.net && !p.base_fees && !p.quote_fees);
        CHECK(p.apply_fill(spot,Side::buy,d,unit,spot.base));
        CHECK(p.net==unit-1 && p.base_fees==-1 && !p.quote_fees);
        CHECK(p.apply_fill(spot,Side::buy,d,unit,spot.quote_currency()));
        CHECK(p.net==2*unit-1 && p.quote_fees==-1);
    });
    CHECK(!allocations.calls);
}
