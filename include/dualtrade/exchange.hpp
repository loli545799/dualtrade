#pragma once
#include "manager.hpp"
#include <array>
#include <concepts>

namespace dt {
enum class Endpoint { websocket, subscription, time, rules, quote };

// Adapters are stateless. All mutable state belongs to a connection, gateway
// or instrument. The three contracts can be implemented by separate bases.
template<class A>
concept MarketDataAdapter = requires(const Market& m, std::string_view text, Endpoint endpoint) {
    { A::traits } -> std::convertible_to<ExchangeTraits>;
    { A::symbol(text,A::traits) } -> std::same_as<std::string>;
    { A::path(m,endpoint) } -> std::same_as<std::string>;
    { A::time(text) } -> std::same_as<std::int64_t>;
    { A::rules(m,text) } -> std::same_as<Rules>;
    { A::quote(m,text) } -> std::same_as<Quote>;
    { A::frame(m,text) } -> std::same_as<std::optional<Quote>>;
};
template<class A>
concept TradingAdapter = requires(const Market& m, const Keys& k, Action a, const Order& o,
                                  std::int64_t ms, const Reply& r) {
    { A::sign(m,k,a,o,ms) } -> std::same_as<Request>;
    { A::report(m,a,o,r) } -> std::same_as<Report>;
};
template<class A>
concept AccountAdapter = requires(const Market& m, Action a, const Reply& r) {
    { A::account(m,a,r) } -> std::same_as<void>;
    { A::snapshot(m,r,static_cast<const Reply*>(nullptr)) } -> std::same_as<AccountSnapshot>;
};
template<class A>
concept ExchangeAdapter = MarketDataAdapter<A> && TradingAdapter<A> && AccountAdapter<A>;

inline void validate_quote(Quote& q) {
    if (q.bid<=0 || q.ask<=q.bid || q.bid_size<=0 || q.ask_size<=0)
        throw std::runtime_error("invalid top of book");
    q.received=Clock::now();
}

template<MarketDataAdapter A>
std::optional<Quote> decode_frame(const Market& m, std::string_view text) {
    auto q=A::frame(m,text);
    if (q) {
        validate_quote(*q);
        q->source=m.key();
    }
    return q;
}

// Bound once, never mutated. Dynamic callers share the same implementation as
// statically dispatched sessions. No string lookup per frame or per order.
struct ExchangeOps {
    ExchangeTraits traits;
    std::string (*symbol)(std::string_view, const ExchangeTraits&);
    std::string (*path)(const Market&, Endpoint);
    std::int64_t (*time)(std::string_view);
    Rules (*rules)(const Market&, std::string_view);
    Quote (*quote)(const Market&, std::string_view);
    std::optional<Quote> (*frame)(const Market&, std::string_view);
    Request (*sign)(const Market&, const Keys&, Action, const Order&, std::int64_t){};
    Report (*report)(const Market&, Action, const Order&, const Reply&){};
    void (*account)(const Market&, Action, const Reply&){};
    AccountSnapshot (*snapshot)(const Market&, const Reply&, const Reply*){};
    void (*pending)(const Market&, OrderManager&, const Reply&, const OnOrder&){};
};

template<MarketDataAdapter A>
inline constexpr ExchangeOps exchange_ops=[] {
    ExchangeOps ops{A::traits, A::symbol, A::path, A::time, A::rules, A::quote, decode_frame<A>};
    // Read-only registrations have no private callbacks or credentials.
    if constexpr (ExchangeAdapter<A>) {
        ops.sign=A::sign;
        ops.report=A::report;
        ops.account=A::account;
        ops.snapshot=A::snapshot;
        if constexpr (requires { &A::pending; }) ops.pending=A::pending;
    }
    return ops;
}();

template<class... Adapters>
struct ExchangeRegistry {
    static_assert(sizeof...(Adapters)>0 && (MarketDataAdapter<Adapters> && ...));
    static_assert(((TradingAdapter<Adapters> == AccountAdapter<Adapters>) && ...),
                  "private registrations require both trading and account operations");
    static_assert(((!ExchangeAdapter<Adapters> || !Adapters::traits.key_prefix.empty()) && ...),
                  "private registrations require a credential prefix");
    static constexpr std::array ids{Adapters::traits.id...};
    static constexpr std::array entries{&exchange_ops<Adapters>...};
    static_assert([] {
        for (std::size_t i=0; i<entries.size(); ++i) {
            const auto& t=entries[i]->traits;
            if (t.name.empty() || t.name=="all" || t.rest_host.empty() || t.ws_host.empty() ||
                t.content_type.empty() || t.quote_currency.empty() ||
                t.demo_header.empty()!=t.demo_value.empty() ||
                (t.separate_positions && !t.perpetual)) return false;
            for (std::size_t j=0; j<i; ++j)
                if (ids[i]==ids[j] || t.name==entries[j]->traits.name) return false;
        }
        return true;
    }(), "invalid or duplicate exchange registration");

    static const ExchangeOps& get(Venue id) {
        for (auto* ops:entries) if (ops->traits.id==id) return *ops;
        throw std::invalid_argument("unknown market");
    }
    static Market make(std::string_view selector, std::string base="BTC") {
        for (auto* ops:entries)
            if (ops->traits.name==selector) return Market(*ops,std::move(base));
        throw std::invalid_argument("unknown market");
    }
    // Match by registration identity, including for separately compiled test registries.
    template<class F> static void visit(const Market& m, F&& f) {
        if (!(((&m.adapter()==&exchange_ops<Adapters>) &&
              (f.template operator()<Adapters>(),true)) || ...))
            throw std::invalid_argument("market belongs to a different registry");
    }
};
} // namespace dt
