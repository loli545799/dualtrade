#include "dualtrade/builtin.hpp"
#include "adapters/json.hpp"
#include "adapters/digits.hpp"
#include <algorithm>
#include <limits>

namespace dt {
constinit const std::span<const Venue> venues{Exchanges::ids};
std::string_view name(Venue v) { return Exchanges::get(v).traits.name; }
bool swap(Venue v) { return Exchanges::get(v).traits.perpetual; }

static std::string validate_base(std::string asset) {
    require(!asset.empty() && asset.size() <= 20 &&
        asset.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") == std::string::npos,
        "base asset must be uppercase letters or digits");
    return asset;
}

Market::Market(Venue v, std::string asset) : Market(Exchanges::get(v),std::move(asset)) {}
Market::Market(const ExchangeOps& ops, std::string asset)
    : exchange_(&ops), venue(ops.traits.id), base(validate_base(std::move(asset))),
      symbol(ops.symbol(base,ops.traits)) {
    key_.exchange = &ops;
    std::copy(base.begin(),base.end(),key_.base.begin());
    require(!symbol.empty(), "empty venue symbol");
}
const ExchangeTraits& Market::traits() const noexcept { return exchange_->traits; }
bool Market::supports_limit_orders() const noexcept {
    return traits().orders==OrderSupport::limit_ioc_fok;
}
bool Market::supports_trading() const noexcept {
    return !live_data() && exchange_->sign && exchange_->report && exchange_->account && exchange_->snapshot;
}
bool Market::same_security(const Market& other) const noexcept {
    if (exchange()==ExchangeId::custom || other.exchange()==ExchangeId::custom)
        return exchange_==other.exchange_ && base==other.base;
    return exchange()==other.exchange() && product()==other.product() &&
           quote_currency()==other.quote_currency() && base==other.base;
}
Market Market::public_feed() const {
    const auto& endpoints=traits().live;
    require(!endpoints.rest.empty() && !endpoints.ws.empty() && !endpoints.port.empty(),
            "live public data unavailable");
    auto feed=*this;
    feed.key_.live_data=true;
    return feed;
}
std::string Market::host() const { return std::string(live_data()?traits().live.rest:traits().rest_host); }
std::string Market::ws_host() const { return std::string(live_data()?traits().live.ws:traits().ws_host); }
std::string Market::ws_port() const { return live_data()?std::string(traits().live.port):"443"; }
std::string Market::ws_path() const { return exchange_->path(*this,Endpoint::websocket); }
std::string Market::subscription() const { return exchange_->path(*this,Endpoint::subscription); }
std::string Market::time_path() const { return exchange_->path(*this,Endpoint::time); }
std::string Market::rules_path() const { return exchange_->path(*this,Endpoint::rules); }
std::string Market::quote_path() const { return exchange_->path(*this,Endpoint::quote); }

AmountError parse_amount(std::string_view s, Fixed& output) noexcept {
    // Unscaled nonnegative integer, rejecting precision loss and overflow.
    constexpr auto limit = std::numeric_limits<Fixed>::max();
    if (!(!s.empty() && s.front() != '.' && s.back() != '.')) return AmountError::invalid;
    Fixed result = 0;
    int fractional = -1;
    for (char c : s) {
        if (c == '.' && fractional == -1) {
            fractional = 0;
            continue;
        }
        if (!(c >= '0' && c <= '9')) return AmountError::invalid;
        if (fractional == 8) {
            if (!(c == '0')) return AmountError::invalid;
            continue;
        }
        const int digit = c - '0';
        if (result > (limit - digit) / 10) return AmountError::overflow;
        result = result * 10 + digit;
        if (fractional >= 0) ++fractional;
    }
    constexpr Fixed scale[]{unit, 10000000, 1000000, 100000, 10000, 1000, 100, 10, 1};
    auto factor = scale[std::max(fractional, 0)];
    if (result > limit / factor) return AmountError::overflow;
    output = result * factor;
    return AmountError::none;
}

Fixed decimal(std::string_view s) {
    Fixed result;
    auto code=parse_amount(s,result);
    if (code==AmountError::overflow) throw std::overflow_error("decimal overflow");
    require(code==AmountError::none,"invalid decimal");
    return result;
}

std::string format(Fixed x) {
    return std::string(detail::Digits{}.amount(x));
}

std::int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
std::int64_t server_time(const Market& m, std::string_view body) {
    auto t=m.adapter().time(body);
    require(t > 1'500'000'000'000 && t < 4'102'444'800'000, "invalid exchange clock");
    return t;
}
std::int64_t server_time(Venue v, std::string_view body) { return server_time(Market(v),body); }

Rules parse_rules(const Market& m, std::string_view body) {
    auto r=m.adapter().rules(m,body);
    require(r.step > 0 && r.tick > 0 && r.min_qty > 0 && r.max_qty >= r.min_qty
        && r.contract > 0, "incomplete rules");
    return r;
}

Quote parse_quote(const Market& m, std::string_view body) {
    auto q=m.adapter().quote(m,body);
    validate_quote(q);
    q.source=m.key();
    return q;
}

std::optional<Quote> parse_frame(const Market& m, std::string_view frame) {
    return m.adapter().frame(m,frame);
}
} // namespace dt
