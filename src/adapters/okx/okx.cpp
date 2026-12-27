#include "adapters/adapter_support.hpp"
#include "okx_json.hpp"
#include "adapters/wire.hpp"
#include "dualtrade/position.hpp"
#include <openssl/evp.h>
#include <cstdio>
#include <ctime>

namespace dt {
using namespace protocol;
std::string OkxProtocol::symbol(std::string_view base, const ExchangeTraits& t) {
    return std::string(base)+(t.perpetual ? "-USDT-SWAP" : "-USDT");
}

std::string OkxProtocol::path(const Market& m, Endpoint ep) {
    switch (ep) {
        case Endpoint::websocket: return "/ws/v5/public";
        case Endpoint::subscription:
            return R"({"op":"subscribe","args":[{"channel":"bbo-tbt","instId":")"+m.symbol+R"("}]})";
        case Endpoint::time: return "/api/v5/public/time";
        case Endpoint::rules: return std::string("/api/v5/public/instruments?instType=")
            +(m.traits().perpetual ? "SWAP" : "SPOT")+"&instId="+m.symbol;
        case Endpoint::quote: return "/api/v5/market/ticker?instId="+m.symbol;
    }
    throw std::invalid_argument("unknown OKX endpoint");
}

std::int64_t OkxProtocol::time(std::string_view body) {
    auto root=json::parse(body);
    auto code=integer(root.at("code"));
    if (code) throw_okx_error(code);
    return integer(okx_data(root).at("ts"));
}

Rules OkxProtocol::rules(const Market& m, std::string_view body) {
    auto root=json::parse(body);
    const auto& row=okx_data(root);
    require(str(row, "instId") == m.symbol && str(row, "state") == "live", "instrument unavailable");
    Rules r;
    r.tick = number(row, "tickSz");
    if (auto* code = row.as_object().if_contains("instIdCode"); code && !code->is_null())
        r.inst_id_code = integer(*code);
    r.step = number(row, "lotSz");
    r.min_qty = number(row, "minSz");
    r.max_qty = upper_limit(row, "maxLmtSz");
    if (m.traits().perpetual) {
        require(str(row, "instType") == "SWAP" && str(row, "ctType") == "linear"
            && str(row, "settleCcy") == "USDT" && str(row, "ctValCcy") == m.base
            && number(row, "ctMult") == unit, "unsupported contract");
        r.contract = number(row, "ctVal");
    } else {
        require(str(row, "instType") == "SPOT" && str(row, "quoteCcy") == "USDT"
            && str(row, "baseCcy") == m.base, "expected USDT spot");
        if (!str(row, "maxLmtAmt").empty()) r.max_notional = upper_limit(row, "maxLmtAmt");
    }
    return r;
}

Quote OkxProtocol::quote(const Market& m, std::string_view body) {
    auto root=json::parse(body);
    const auto& row=okx_data(root);
    require(str(row,"instId")==m.symbol,"wrong OKX quote");
    return {number(row,"bidPx"), number(row,"askPx"), number(row,"bidSz"), number(row,"askSz")};
}

std::optional<Quote> OkxProtocol::frame(const Market& m, std::string_view frame) {
    if (frame == "pong") return {};
    // All JSON data dies before the frame returns. No strings survive the arena.
    unsigned char scratch[8192];
    json::static_resource arena(scratch);
    auto root = json::parse(frame, &arena);
    Quote q;
    if (auto* event = root.as_object().if_contains("event")) {
        require(event->as_string() == "subscribe" || event->as_string() == "notice",
                "OKX subscription failed");
        return {};
    }
    auto& arg = root.at("arg");
    require(str(arg, "instId") == m.symbol && str(arg, "channel") == "bbo-tbt", "wrong OKX stream");
    const auto& row = only_row(root);
    require(wire::matches_optional_instrument(row,m), "wrong OKX quote instrument");
    const auto& b = row.at("bids").as_array().at(0).as_array();
    const auto& a = row.at("asks").as_array().at(0).as_array();
    q = {decimal(b.at(0).as_string()), decimal(a.at(0).as_string()),
         decimal(b.at(1).as_string()), decimal(a.at(1).as_string()),
         row.at("seqId").to_number<std::uint64_t>()};
    require(wire::integer(wire::field(row,"ts"),q.exchange_ms) && q.exchange_ms>0,
            "invalid OKX quote timestamp");
    return q;
}

namespace {
std::string base64(const Digest& bytes) {
    unsigned char buf[45];
    auto len = EVP_EncodeBlock(buf, bytes.data(), bytes.size());
    require(len == 44, "base64 failed");
    return {reinterpret_cast<char*>(buf), 44};
}
std::string iso8601(std::int64_t ms) {
    std::time_t seconds = ms / 1000;
    std::tm utc{};
    char buf[32];
    require(gmtime_r(&seconds, &utc) && std::strftime(buf, 21, "%Y-%m-%dT%H:%M:%S", &utc) == 19,
        "timestamp out of range");
    std::snprintf(buf + 19, 13, ".%03dZ", static_cast<int>(ms % 1000));
    return buf;
}

Request okx_request(const Market& m, Action action, const Order& o) {
    if (action == Action::positions) return Request("/api/v5/account/positions?instId="+m.symbol);
    if (action == Action::pending)
        return Request("/api/v5/trade/orders-pending?instId=" + m.symbol + "&limit=100");
    if (action == Action::account) return Request("/api/v5/account/balance");
    if (action == Action::mode) return Request("/api/v5/account/config");
    if (action == Action::query)
        return Request("/api/v5/trade/order?instId=" + m.symbol + "&clOrdId=" + std::string(o.id));
    json::object obj{{"instId", m.symbol}, {"clOrdId", std::string_view(o.id)}};
    if (action == Action::cancel)
        return Request("/api/v5/trade/cancel-order", "POST", json::serialize(obj));
    obj["tdMode"] = m.traits().perpetual ? "cross" : "cash";
    obj["side"] = o.side == Side::buy ? "buy" : "sell";
    obj["ordType"] = name(o.type);
    obj["px"] = format(o.price);
    obj["sz"] = format(o.size);
    if (o.reduce_only) obj["reduceOnly"] = true;
    return Request("/api/v5/trade/order", "POST", json::serialize(obj));
}

void check_code(std::int64_t code, const std::string& message) {
    if (code == 50011 || code == 50061) throw Throttled(message);
    if (code == 51008 || code == 51000) throw Refused(message);
}

// A refusal can close a submitted order. A missing or foreign client ID
// must instead take the ambiguous-write reconciliation path.
void check_order_code(std::int64_t code,const std::string& message,
                      const json::value& root,std::string_view placed) {
    if (!placed.empty() && (code==51008 || code==51000)) {
        auto* data=root.as_object().if_contains("data");
        if (!data || !data->is_array() || data->as_array().size()!=1 ||
            !data->at(0).is_object() || !data->at(0).as_object().contains("clOrdId") ||
            str(data->at(0),"clOrdId")!=placed)
            throw ApiError("uncorrelated OKX placement refusal");
    }
    check_code(code,message);
}

json::value response(const Reply& reply, std::string_view placed={}) {
    check_status(reply);
    auto root=json::parse(reply.body);
    auto* code=root.as_object().if_contains("code");
    if (reply.status==200 && code && code->as_string()=="0") return root;
    auto why="HTTP "+std::to_string(reply.status);
    if (code) {
        auto value=integer(*code);
        why+=" code="+std::to_string(value);
        if (reply.status < 500) check_order_code(value,why,root,placed);
    }
    auto* rows=root.as_object().if_contains("data");
    if (rows && rows->is_array() && !rows->as_array().empty()) {
        if (auto* sub=rows->at(0).as_object().if_contains("sCode")) {
            auto value=integer(*sub);
            why+=" sCode="+std::to_string(value);
            if (reply.status < 500) check_order_code(value,why,root,placed);
        }
    }
    throw ApiError(why);
}
} // namespace

std::string okx_ws_login(const Keys& keys, std::int64_t timestamp_ms) {
    require(valid_header(keys.key) && valid_header(keys.passphrase) && !keys.secret.empty(),
            "missing OKX demo credentials");
    auto ts = std::to_string(timestamp_ms / 1000);
    auto signature = base64(mac(keys.secret, ts + "GET/users/self/verify"));
    json::object arg{{"apiKey",keys.key},{"passphrase",keys.passphrase},{"timestamp",ts},{"sign",signature}};
    return json::serialize(json::object{{"op","login"},{"args",json::array{arg}}});
}

Request OkxProtocol::sign(const Market& market, const Keys& keys, Action a, const Order& order, std::int64_t ms) {
    require(valid_header(keys.passphrase), "missing or invalid OKX demo passphrase");
    auto r = okx_request(market, a, order);
    auto timestamp = iso8601(ms);
    auto signature = base64(mac(keys.secret, timestamp + r.method + r.path + r.body));
    r.headers = {{"OK-ACCESS-KEY", keys.key}, {"OK-ACCESS-SIGN", signature},
                 {"OK-ACCESS-TIMESTAMP", timestamp}, {"OK-ACCESS-PASSPHRASE", keys.passphrase},
                 {"x-simulated-trading", "1"}};
    return r;
}

void OkxProtocol::account(const Market&, Action action, const Reply& reply) {
    auto root=response(reply);
    if (action==Action::mode) {
        const auto& row=only_row(root);
        require(str(row,"posMode")=="net_mode" && str(row,"acctLv")!="1",
                "need OKX derivatives-enabled net mode");
    } else require(only_row(root).at("details").is_array(), "invalid OKX balance");
}

AccountSnapshot OkxProtocol::snapshot(const Market& m, const Reply& account_reply, const Reply* positions) {
    auto root=response(account_reply);
    AccountSnapshot result;
    for (const auto& row:only_row(root).at("details").as_array())
        result.balances.push_back({std::string(str(row,"ccy")),optional_amount(row,"availBal"),
                                   amount(str(row,"cashBal")),{}});
    if (m.traits().perpetual) {
        require(positions,"missing OKX positions response");
        auto data=response(*positions);
        for (const auto& row:data.at("data").as_array()) {
            require(str(row,"instId")==m.symbol && str(row,"instType")=="SWAP" &&
                    str(row,"posSide")=="net","unexpected OKX position");
            result.positions.push_back({m.symbol,amount(str(row,"pos")),PositionUnit::contracts,
                                        optional_amount(row,"avgPx").value_or("")});
        }
    }
    return result;
}

[[noreturn]] void throw_okx_error(std::int64_t code) {
    const auto reason = "OKX code=" + std::to_string(code);
    check_code(code, reason);
    throw ApiError(reason);
}

void validate_okx_ack(const json::value& root, std::string_view id) {
    const auto code = integer(root.at("code"));
    if (code) check_order_code(code, "OKX code=" + std::to_string(code),root,id);
    const auto& row = only_row(root);
    if (str(row, "sCode") != "0") {
        const auto value = integer(row.at("sCode"));
        auto reason = "OKX sCode=" + std::to_string(value);
        check_order_code(value, reason,root,id);
        throw ApiError(reason);
    }
    require(!code && str(row, "clOrdId") == id && !str(row, "ordId").empty(), "wrong OKX ack");
}

// https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-order-channel
// fee is cumulative (spot has separate rebate fields in some cases).
// fillFee is signed for this update alone, negative charge / positive rebate.
// Never add fillFee to fee, or reinterpret a base-currency fee as USDT.
static bool execution_fields(const json::value& row,Report& r) {
    auto text=[&](auto& target,std::string_view key) {
        auto v=wire::field(row,key);
        if (!v) return true;
        auto s=wire::text(v);
        if (!v->is_string() || s.size()>target.capacity()) return false;
        target.assign(s.data(),s.size());
        return true;
    };
    auto amount=[&](Fixed& dest,std::string_view key,bool signed_value=false) {
        auto v=wire::field(row,key);
        if (!v) return true;
        if (!v->is_string()) return false;
        auto s=wire::text(v);
        if (s.empty()) return true;
        return accounting_amount(s,dest) && (signed_value || dest>=0);
    };
    r.has_fee=!wire::text(row,"fee").empty();
    auto time=wire::field(row,"fillTime");
    if (!text(r.exchange_id,"ordId") || !text(r.trade_id,"tradeId") || !text(r.fee_ccy,"feeCcy") ||
        !amount(r.average,"avgPx") || !amount(r.fill_price,"fillPx") ||
        !amount(r.fill_size,"fillSz") || !amount(r.fee,"fee",true) ||
        (time && !(time->is_string() && time->as_string().empty()) &&
         (!wire::integer(time,r.fill_time) || r.fill_time<0))) return false;
    r.value=__int128_t(r.average)*r.filled;
    return true;
}

Report OkxProtocol::report(const Market& m, Action action, const Order& o, const Reply& reply) {
    auto root=response(reply,action==Action::place ? std::string_view(o.id) : std::string_view{});
    if (action != Action::query) {
        validate_okx_ack(root, o.id);
        return {State::accepted, 0}; // Cancel acceptance still needs reconciliation.
    }
    const auto& row = only_row(root);
    require(str(row, "clOrdId") == o.id && str(row, "instId") == m.symbol, "wrong OKX order");
    Report report{parse_state(str(row,"state")),number(row,"accFillSz")};
    require(execution_fields(row,report),"invalid OKX execution fields");
    return report;
}
bool login_ok(std::string_view message) {
    auto root = json::parse(message);
    return str(root, "event") == "login" && str(root, "code") == "0";
}

static bool apply_rows(const Market& m, OrderManager& orders, const json::array& rows,
                       const OnOrder& callback, Order& o) {
    for (const auto& row:rows) {
        auto symbol=wire::text(row,"instId");
        if (symbol.empty()) return false;
        if (symbol!=m.symbol) continue;
        auto client=wire::field(row,"clOrdId");
        if (!client || !client->is_string()) return false;
        auto id=wire::text(client);
        if (!valid_id(id)) continue;
        auto side=wire::text(row,"side");
        auto state=try_state(wire::text(row,"state"));
        std::int64_t time;
        Fixed filled;
        if ((side!="buy" && side!="sell") || !state ||
            !wire::amount(wire::text(row,"px"),o.price) || !o.price ||
            !wire::amount(wire::text(row,"sz"),o.size) || !o.size ||
            !wire::amount(wire::text(row,"accFillSz"),filled) ||
            !wire::integer(wire::field(row,"uTime"),time) || time<0) return false;
        o.id.assign(id);
        o.side=side=="buy" ? Side::buy : Side::sell;
        o.reduce_only=false;
        if (auto flag=wire::field(row,"reduceOnly")) {
            if (flag->is_bool()) o.reduce_only=flag->as_bool();
            else if (wire::text(flag)=="true") o.reduce_only=true;
            else if (wire::text(flag)!="false") return false;
        }
        auto existing=orders.find(id);
        o.type=existing ? existing->order.type : OrderType::post_only;
        o.parent=existing ? existing->order.parent : 0;
        if (auto field=wire::field(row,"ordType")) {
            auto type=wire::text(field);
            for (auto v:{OrderType::post_only,OrderType::limit,OrderType::ioc,OrderType::fok})
                if (type==name(v)) o.type=v;
            if (type!=name(o.type) || (existing && existing->order.size && existing->order.type!=o.type))
                return false;
        }
        Report report{*state,filled};
        if (!execution_fields(row,report)) return false;
        auto applied=orders.try_apply(o,report,time);
        if (!applied) return false;
        if (*applied && callback) callback(orders.at(id));
    }
    return true;
}

OrderEvent apply_order_frame(const Market& m, OrderManager& orders, std::string_view message,
                             const OnOrder& callback) {
    unsigned char scratch[32768];
    json::monotonic_resource arena(scratch);
    Order temp;
    auto event=apply_order_message(m, orders, json::parse(message, &arena), callback, temp);
    require(event!=OrderEvent::malformed,"invalid order push");
    return event;
}

OrderEvent apply_order_message(const Market& m, OrderManager& orders, const json::value& root,
                               const OnOrder& callback, Order& temp) {
    if (!okx(m)) return OrderEvent::malformed;
    auto event=wire::field(root,"event");
    if (event) {
        auto type=wire::text(event);
        if (type=="notice" || (type=="channel-conn-count" && wire::text(root,"channel")=="orders"))
            return OrderEvent::notice;
        if (type!="subscribe") return OrderEvent::malformed;
    }
    if (!wire::matches(root,m,"orders") ||
        wire::text(*wire::field(root,"arg"),"instType")!=(m.traits().perpetual ? "SWAP" : "SPOT"))
        return OrderEvent::malformed;
    if (event) return OrderEvent::subscribe;
    auto rows=wire::array(root,"data");
    return rows && apply_rows(m,orders,*rows,callback,temp) ? OrderEvent::update : OrderEvent::malformed;
}

void OkxProtocol::pending(const Market& m, OrderManager& orders, const Reply& reply, const OnOrder& callback) {
    check_status(reply);
    require(reply.status == 200, "pending order query failed");
    auto root = json::parse(reply.body);
    require(str(root,"code") == "0", "OKX pending order query failed");
    const auto& rows = root.at("data").as_array();
    require(rows.size() < 100, "pending order page full, cannot confirm complete snapshot");
    Order temp;
    require(apply_rows(m, orders, rows, callback, temp),"invalid pending order");
}
} // namespace dt
