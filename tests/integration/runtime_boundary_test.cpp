#include "dualtrade/builtin.hpp"
#include "dualtrade/runner.hpp"
#include "runtime/strategy_run.hpp"
#include <atomic>

using namespace dt;
#define CHECK(expr) do { if (!(expr)) throw std::runtime_error(#expr); } while (false)

namespace {
// Identical venue and product metadata do not grant access to private callbacks.
struct FeedOnly {
    static constexpr ExchangeTraits traits{Venue::okx_spot,"quotes","r.invalid","w.invalid","",
        false,false,"text/plain",{},{},false,{},ExchangeId::okx};
    static std::string symbol(std::string_view base,const ExchangeTraits&) {return std::string(base)+"-USDT";}
    static std::string path(const Market&,Endpoint) {return "/";}
    static std::int64_t time(std::string_view) {return now_ms();}
    static Rules rules(const Market&,std::string_view) {return {unit,unit,unit,unit};}
    static Quote quote(const Market&,std::string_view) {return {unit,2*unit,unit,unit};}
    static std::optional<Quote> frame(const Market& m,std::string_view text) {return quote(m,text);}
};
static_assert(MarketDataAdapter<FeedOnly> && !TradingAdapter<FeedOnly> && !AccountAdapter<FeedOnly>);
struct NoIO final : Transport {
    Reply send(const Request&) override {std::terminate();}
};
template<class F> void rejects(F f,std::string_view error) {
    try {f();}
    catch (const std::exception& e) {CHECK(e.what()==error);return;}
    throw std::runtime_error("expected rejection");
}
}

int main() {
    const auto feed=ExchangeRegistry<FeedOnly>::make("quotes");
    const Market spot(Venue::okx_spot),swap(Venue::okx_swap),other(Venue::binance_spot);
    CHECK(!okx(feed) && !feed.supports_trading() && !feed.supports_limit_orders());
    CHECK(spot.supports_trading() && !spot.public_feed().supports_trading());
    CHECK(feed.same_security(spot) && spot.same_security(spot.public_feed()));
    CHECK(!feed.same_instrument(spot) && !spot.same_instrument(spot.public_feed()));
    CHECK(!spot.same_security(swap) && !spot.same_security(other));
    CHECK(swap.product()==ProductType::linear_perpetual && other.exchange()==ExchangeId::binance);
    CHECK(parse_frame(feed,"quote")->source==feed.key());
    NoIO transport;
    rejects([&]{Gateway gateway({feed,transport},{});},"trading unsupported");
    rejects([&]{sign(feed,{},Action::account,{},1);},"trading unsupported");
    rejects([&]{parse_report(feed,Action::query,{},{});},"trading unsupported");
    rejects([&]{check_account(feed,Action::account,{});},"account unsupported");

    std::array symbols{Symbol{spot,1},Symbol{other,2},Symbol{feed,3}};
    std::array<std::atomic<unsigned>,3> counts{};
    run_workers(symbols,{2},[&](unsigned lane,auto ids,RiskLane&) {
        CHECK(lane<2 && !ids.empty());
        for (auto id:ids) ++counts.at(id);
    });
    for (auto& count:counts) CHECK(count==1);
    // Preflight must reject the whole batch before a network session starts.
    rejects([&]{run_multi(symbols,{});},"OKX market required");
    std::array unsupported{Symbol{feed}};
    MultiOptions shadow;
    shadow.shadow=true;
    rejects([&]{run_multi(unsupported,shadow);},"OKX market required");
    strategy::Options options;
    options.strategy="sample";
    options.paper=true;
    rejects([&]{strategy::run(unsupported,options,nullptr);},"market belongs to a different registry");
    rejects([&]{strategy::run(symbols,options,nullptr);},"incompatible strategy session");
    symbols[1].weight=0;
    rejects([&]{run_workers(symbols,{2},{});},"expected positive weight");
    symbols[1].weight=2;
    std::array duplicate{symbols[1],symbols[1]};
    rejects([&]{run_workers(duplicate,{1},{});},"duplicate symbol");
}
