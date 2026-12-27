#include "adapters/adapter_support.hpp"

namespace dt {
using namespace protocol;

std::string BinanceProtocol::symbol(std::string_view base, const ExchangeTraits&) {
    return std::string(base)+"USDT";
}

std::string BinanceProtocol::path(const Market& m, Endpoint ep) {
    const bool um=m.traits().perpetual;
    switch (ep) {
        case Endpoint::websocket: {
            auto lower=m.symbol;
            for (char& c:lower) if (c>='A' && c<='Z') c+='a'-'A';
            return (um ? "/public/ws/" : "/ws/")+lower+"@bookTicker";
        }
        case Endpoint::subscription: return {};
        case Endpoint::time: return um ? "/fapi/v1/time" : "/api/v3/time";
        case Endpoint::rules: return um ? "/fapi/v1/exchangeInfo" : "/api/v3/exchangeInfo?symbol="+m.symbol;
        case Endpoint::quote: return (um ? "/fapi/v1/" : "/api/v3/")+std::string("ticker/bookTicker?symbol=")+m.symbol;
    }
    throw std::invalid_argument("unknown Binance endpoint");
}

std::int64_t BinanceProtocol::time(std::string_view body) {
    return integer(json::parse(body).at("serverTime"));
}

Rules BinanceProtocol::rules(const Market& m, std::string_view body) {
    auto root=json::parse(body);
    for (const auto& row : root.at("symbols").as_array()) {
        if (str(row, "symbol") != m.symbol) continue;
        require(str(row, "status") == "TRADING" && str(row, "quoteAsset") == "USDT"
            && str(row, "baseAsset") == m.base, "symbol is unavailable");
        if (m.traits().perpetual) {
            require(str(row, "contractType") == "PERPETUAL" && str(row, "marginAsset") == "USDT",
                    "expected USDT perpetual");
        } else {
            require(row.at("isSpotTradingAllowed").as_bool(), "spot trading disabled");
        }
        Rules r;
        for (const auto& f : row.at("filters").as_array()) {
            auto filter = str(f, "filterType");
            if (filter == "PRICE_FILTER") {
                r.tick = number(f, "tickSize");
                r.min_px = number(f, "minPrice");
                r.max_px = upper_limit(f, "maxPrice");
            } else if (filter == "LOT_SIZE") {
                r.step = number(f, "stepSize");
                r.min_qty = number(f, "minQty");
                r.max_qty = upper_limit(f, "maxQty");
            } else if (filter == "NOTIONAL") {
                r.min_notional = number(f, "minNotional");
                r.max_notional = upper_limit(f, "maxNotional");
            } else if (filter == "MIN_NOTIONAL") {
                r.min_notional = number(f, m.traits().perpetual ? "notional" : "minNotional");
            }
        }
        require(r.min_notional > 0, "missing Binance notional filter");
        return r;
    }
    throw std::runtime_error("symbol missing in exchangeInfo");
}

Quote BinanceProtocol::quote(const Market& m, std::string_view body) {
    auto root=json::parse(body);
    require(str(root,"symbol")==m.symbol, "wrong Binance quote");
    return {number(root,"bidPrice"), number(root,"askPrice"), number(root,"bidQty"), number(root,"askQty")};
}

std::optional<Quote> BinanceProtocol::frame(const Market& m, std::string_view frame) {
    if (frame == "pong") return {};
    // All JSON data dies before the frame returns. No strings survive the arena.
    unsigned char scratch[8192];
    json::static_resource arena(scratch);
    auto root = json::parse(frame, &arena);
    Quote q;
    require(str(root, "s") == m.symbol, "wrong Binance stream");
    q = {number(root,"b"), number(root,"a"), number(root,"B"), number(root,"A"),
         root.at("u").to_number<std::uint64_t>()};
    return q;
}

namespace {
std::string hex(const Digest& bytes) {
    constexpr auto chars = "0123456789abcdef";
    std::string s;
    s.reserve(64);
    for (auto b : bytes) {
        s += chars[b >> 4];
        s += chars[b & 15];
    }
    return s;
}
Request binance(const Market& m, Action action, const Order& o) {
    bool um = m.traits().perpetual;
    if (action == Action::account) return Request(um ? "/fapi/v3/account" : "/api/v3/account");
    if (action == Action::mode) return Request("/fapi/v1/positionSide/dual");
    auto path = (um ? "/fapi/v1/order?symbol=" : "/api/v3/order?symbol=") + m.symbol;
    if (action != Action::place)
        return Request(path + "&origClientOrderId=" + std::string(o.id), action == Action::cancel ? "DELETE" : "GET");
    path += o.side == Side::buy ? "&side=BUY" : "&side=SELL";
    path += um ? "&type=LIMIT&timeInForce=GTX" : "&type=LIMIT_MAKER";
    path += "&quantity=" + format(o.size) + "&price=" + format(o.price)
         + "&newClientOrderId=" + std::string(o.id) + (um ? "&newOrderRespType=ACK" : "&newOrderRespType=RESULT");
    if (o.reduce_only) path += "&reduceOnly=true";
    return Request(std::move(path), "POST");
}

json::value response(const Reply& reply) {
    check_status(reply);
    auto root=json::parse(reply.body);
    auto* code=root.as_object().if_contains("code");
    if (reply.status==200 && !code) return root;
    auto why="HTTP "+std::to_string(reply.status);
    if (code) {
        const auto value=integer(*code);
        why+=" code="+std::to_string(value);
        if (reply.status<500) {
            if (value==-1003 || value==-1015) throw Throttled(why);
            if (value==-2010 || value==-5022 || value==-1022 || value==-2015 ||
                value==-1013 || value==-2019) throw Refused(why);
        }
    }
    throw ApiError(why);
}
} // namespace

Request BinanceProtocol::sign(const Market& market, const Keys& keys, Action a, const Order& order, std::int64_t ms) {
    auto r = binance(market, a, order);
    r.path += r.path.find('?') == r.path.npos ? "?" : "&";
    r.path += "recvWindow=5000&timestamp=" + std::to_string(ms);
    std::string_view params(r.path);
    params.remove_prefix(params.find('?') + 1);
    auto signature = hex(mac(keys.secret, params));
    r.path += "&signature=" + signature;
    r.headers.emplace_back("X-MBX-APIKEY", keys.key);
    return r;
}

void BinanceProtocol::account(const Market& m, Action action, const Reply& reply) {
    auto root=response(reply);
    if (action==Action::mode) {
        require(!root.at("dualSidePosition").as_bool(), "need Binance one-way mode");
    } else if (m.traits().perpetual) {
        require(root.at("assets").is_array() && root.at("positions").is_array(), "invalid futures account");
    } else {
        require(root.at("balances").is_array() && root.at("canTrade").as_bool(), "spot trading disabled");
    }
}

AccountSnapshot BinanceProtocol::snapshot(const Market& m, const Reply& account_reply, const Reply*) {
    auto root=response(account_reply);
    AccountSnapshot result;
    if (!m.traits().perpetual) {
        for (const auto& row:root.at("balances").as_array())
            result.balances.push_back({std::string(str(row,"asset")),amount(str(row,"free")),
                                       {},amount(str(row,"locked"))});
        return result;
    }
    for (const auto& row:root.at("assets").as_array())
        result.balances.push_back({std::string(str(row,"asset")),amount(str(row,"availableBalance")),
                                   amount(str(row,"walletBalance")),{}});
    for (const auto& row:root.at("positions").as_array()) {
        if (str(row,"symbol")!=m.symbol) continue;
        require(str(row,"positionSide")=="BOTH","expected one-way position");
        result.positions.push_back({m.symbol,amount(str(row,"positionAmt")),PositionUnit::base});
    }
    return result;
}

Report BinanceProtocol::report(const Market& m, Action action, const Order& o, const Reply& reply) {
    auto root=response(reply);
    auto key = action == Action::cancel && root.as_object().contains("origClientOrderId")
        ? "origClientOrderId" : "clientOrderId";
    require(str(root, key) == o.id && str(root, "symbol") == m.symbol, "wrong Binance order");
    if (action == Action::place && !root.as_object().contains("status")) {
        require(integer(root.at("orderId")) > 0, "invalid order ID");
        return {State::accepted, 0};
    }
    return {parse_state(str(root, "status")), number(root, "executedQty")};
}
} // namespace dt
