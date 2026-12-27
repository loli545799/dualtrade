#include "fixtures/fixtures.hpp"
#include <algorithm>
#include <iostream>
#include <limits>
#include <random>
#include <boost/multiprecision/cpp_int.hpp>
#include <stdexcept>

namespace {
using namespace fixtures;
int checks = 0;
#define CHECK(x) do { ++checks; if (!(x)) throw std::runtime_error(std::string("line ") + std::to_string(__LINE__) + " " #x); } while (false)
template<typename F> void rejects(F f) {
    bool caught = false;
    try { f(); } catch (const std::exception&) { caught = true; }
    CHECK(caught);
}
std::string header(const Request& req, const std::string& key) {
    for (auto& [k, v] : req.headers) if (k == key) return v;
    throw std::runtime_error("missing " + key);
}

void markets() {
    for (auto input : {"0", "100", "0.00000001", "0.12345", "92233720368.54775807"})
        CHECK(format(decimal(input)) == input);
    CHECK(decimal("123.0000000000000000") == 123 * unit);
    for (auto bad : {"", ".", "1.", "-1", ".1", "1e3", "1 2", "0.000000001", "1.0.0",
                     "999999999999999999999", "92233720368.54775808", "92233720369"})
        rejects([&] { decimal(bad); });
    rejects([] { Market(Venue::okx_spot, "BTC&sz=5"); });
    Market spot(Venue::binance_spot);
    Market um(Venue::binance_um);
    Market ok(Venue::okx_spot);
    CHECK(spot.host() == "testnet.binance.vision");
    CHECK(um.host() == "demo-fapi.binance.com");
    CHECK(ok.ws_host() == "wspap.okx.com");
    CHECK(um.ws_path() == "/public/ws/btcusdt@bookTicker");
    CHECK(quote(spot.venue).bid_size == decimal("11.01548"));
    CHECK(quote(um.venue).sequence == 504006143128ULL);
    CHECK(quote(ok.venue).bid == decimal("46813.5"));
    CHECK(quote(Venue::okx_swap).ask_size == decimal("0.25"));
    CHECK(filters(ok.venue).max_qty == std::numeric_limits<Fixed>::max());
    CHECK(filters(um.venue).min_notional == 50 * unit);
    CHECK(filters(Venue::okx_swap).contract == decimal("0.01"));
    CHECK(!parse_frame(ok, R"({"event":"subscribe"})"));
    CHECK(!parse_frame(ok, R"({"event":"notice"})"));
    rejects([&] { parse_frame(ok, R"({"event":"error"})"); });
    rejects([&] { parse_frame(ok, swap_frame); });
    rejects([&] { parse_rules(spot, rules[1]); });
    rejects([&] { parse_frame(spot, "{bad"); });
    rejects([&] { parse_frame(spot, R"({"u":5,"s":"BTCUSDT","b":"1","a":"1","A":"1","B":"1"})"); });
    rejects([&] { parse_quote(spot, R"({"symbol":"ETHUSDT"})"); });
    CHECK(server_time(ok.venue, R"({"code":"0","data":[{"ts":"1700000000123"}]})") == stamp);
}
void risk() {
    for (Venue v : fixture_venues) {
        Market m(v);
        auto q = quote(v);
        auto r = filters(v);
        auto good = sample_order(m, r, q);
        check_order(m, good, r, q);
        CHECK(good.price < q.bid && good.size >= r.min_qty);
        auto bad = good;
        bad.price++;
        rejects([&] { check_order(m, bad, r, q); });
        bad = good;
        bad.price = q.ask;
        rejects([&] { check_order(m, bad, r, q); });
        bad = good;
        bad.side = Side::sell;
        rejects([&] { check_order(m, bad, r, q); });
        bad.price = q.ask;
        check_order(m, bad, r, q);
        bad = good;
        bad.size = 100 * unit;
        rejects([&] { check_order(m, bad, r, q); });
        bad = good;
        bad.size = 0;
        rejects([&] { check_order(m, bad, r, q); });
        bad = good;
        bad.price -= 3000 * unit;
        rejects([&] { check_order(m, bad, r, q); });
        q.received -= std::chrono::seconds(3);
        rejects([&] { check_order(m, good, r, q); });
    }
    Market m(Venue::binance_spot);
    auto r = filters(m.venue);
    auto q = quote(m.venue);
    auto o = sample_order(m, r, q);
    o.size = r.min_qty;
    rejects([&] { check_order(m, o, r, q); });
    o.size = decimal("0.001");
    o.reduce_only = true;
    rejects([&] { check_order(m, o, r, q); });
    o.reduce_only = false;
    auto max = std::numeric_limits<Fixed>::max();
    Rules extreme{1, 1, 1, max, 1, max, 0, 0, max};
    rejects([&] { check_order(m, {id,Side::buy,max-1,max}, extreme, {max-1,max,1,1,1,Clock::now()}); });
    auto state = paper_match(o, {State::live}, q);
    CHECK(state.state == State::live);
    q.ask = o.price;
    q.ask_size = o.size / 2;
    state = paper_match(o, state, q);
    CHECK(state.state == State::partial && state.filled == q.ask_size);
    state = paper_match(o, state, q);
    CHECK(state.state == State::filled && state.filled == o.size);
    CHECK(paper_match(o, {State::canceled}, q).state == State::canceled);
}

// Differential check against arbitrary precision without using the production
// multiplication or deviation checks. All non-numeric risk inputs are valid.
void notional_model() {
    using boost::multiprecision::cpp_int;
    std::mt19937_64 random(516);
    Market m(Venue::okx_swap);
    Rules ruleset{1,1,1,INT64_MAX};
    Order o{id,Side::buy,unit,unit};
    Quote q{unit,unit+1,unit,unit,1,Clock::now()};
    auto compare=[&] {
        q.received=Clock::now();
        cpp_int total=cpp_int(o.price)*o.size*ruleset.contract;
        auto ceiling=ruleset.max_notional ? std::min(ruleset.max_notional,demo_cap) : demo_cap;
        bool expected=abs(cpp_int(o.price)-q.bid)*100<=cpp_int(q.bid)*3 &&
            total>=cpp_int(ruleset.min_notional)*unit*unit &&
            total<=cpp_int(ceiling)*unit*unit;
        bool actual=true;
        try { check_order(m,o,ruleset,q); }
        catch (const std::invalid_argument&) { actual=false; }
        CHECK(actual==expected);
    };
    ruleset.min_notional=5*unit;
    for (Fixed n : {5*unit-1,5*unit,5*unit+1,demo_cap-1,demo_cap,demo_cap+1}) {
        o.size=n;
        compare();
    }
    for (int i=0; i<20000; ++i) {
        const bool huge=i%5==0;
        q.bid=1+Fixed(random()%(huge ? INT64_MAX-1 : 1000*unit));
        q.ask=q.bid+1;
        o.price=std::max<Fixed>(1,q.bid-q.bid/10000*Fixed(random()%400));
        o.size=1+Fixed(random()%(huge ? INT64_MAX : 5*unit));
        ruleset.contract=huge ? INT64_MAX : 1+Fixed(random()%unit);
        ruleset.min_notional=Fixed(random()%(10*unit));
        ruleset.max_notional=i%3 ? 0 : Fixed(random()%(400*unit));
        compare();
    }
    q.received=Clock::time_point::min();
    rejects([&]{ check_order(m,o,ruleset,q); });
}

void signatures() {
    // Independent Python hmac/sha256 and base64 vectors, all with dummy keys.
    Order order{id, Side::buy, 45000*unit, decimal("0.01")};
    Market spot(Venue::binance_spot), um(Venue::binance_um), ok(Venue::okx_spot), perp(Venue::okx_swap);
    auto bs = sign(spot, keys, Action::place, order, stamp);
    CHECK(bs.method == "POST" && bs.path.starts_with("/api/v3/order?symbol="));
    CHECK(header(bs, "X-MBX-APIKEY") == "testKey");
    CHECK(bs.path.ends_with("&signature=8514f22619059797c6d4d9b3d39f9f9be6877bd28ad93ba9a6526a4ffef4cd7e"));
    auto get = sign(ok, keys, Action::query, order, stamp);
    CHECK(header(get, "OK-ACCESS-SIGN") == "ou3f6aPKLCFT1kwyc2gyS3DYQ5cfZ6P+fBwwfNZuuhk=");
    CHECK(header(get, "x-simulated-trading") == "1");
    auto cash = sign(ok, keys, Action::place, order, stamp);
    CHECK(cash.body.find(R"("tdMode":"cash")") != std::string::npos);
    order.side = Side::sell;
    order.reduce_only = true;
    auto bu = sign(um, keys, Action::place, order, stamp);
    CHECK(bu.path.ends_with("&signature=bd981a321cf7f22077c9e59c2b5acf644ef382e1f2d926f2445786f8b21923d8"));
    auto post = sign(perp, keys, Action::place, order, stamp);
    CHECK(header(post, "OK-ACCESS-TIMESTAMP") == "2023-11-14T22:13:20.123Z");
    CHECK(header(post, "OK-ACCESS-SIGN") == "Zhqy7tj2XtR0DiOH25OMlAJALl1VsXC3RWTH1ZFsgFo=");
    auto another = sign(perp, {"testKey", "anotherSecret", "testPhrase"}, Action::place, order, stamp);
    CHECK(header(post, "OK-ACCESS-SIGN") != header(another, "OK-ACCESS-SIGN"));
    CHECK(header(post, "OK-ACCESS-SIGN") == header(sign(perp, keys, Action::place, order, stamp), "OK-ACCESS-SIGN"));
    rejects([&] { sign(spot, keys, Action::place, order, stamp); });
    rejects([&] { sign(ok, {"bad\r\n", "xx", "xx"}, Action::account, {}, stamp); });
    rejects([&] { sign(ok, {}, Action::account, {}, stamp); });
    rejects([&] { sign(ok, keys, Action::query, {"bad&id"}, stamp); });
    CHECK(sign(um, keys, Action::cancel, order, stamp).method == "DELETE");
    CHECK(sign(spot, keys, Action::cancel, order, stamp).path.find("origClientOrderId=" + id) != std::string::npos);
    rejects([&] { parse_report(ok, Action::cancel, order, {200,R"({"code":"0","data":[{"sCode":"51008"}]})"}); });
    rejects([&] { parse_report(ok, Action::query, order, {200,R"({"code":"1","data":[{"sCode":"51008"}]})"}); });
    rejects([&] { parse_report(um, Action::query, order, {400,R"({"code":-2013})"}); });
    rejects([&] { parse_report(um, Action::query, order, {200,R"({"symbol":"BTCUSDT","clientOrderId":"other","status":"NEW","executedQty":"0"})"}); });
    rejects([&] { check_account(um.venue, Action::mode, {200,R"({"dualSidePosition":true})"}); });
    rejects([&] { check_account(perp.venue, Action::mode, {200,R"({"code":"0","data":[{"posMode":"long_short_mode","acctLv":"2"}]})"}); });
}

// Simulate delivery followed by a lost response. The server retains its order,
// even though the client only saw an exception.
struct Exchange final : Transport {
    Market market;
    int places{}, cancels{}, queries{};
    bool lose_place{}, lose_cancel{}, fail_query{}, race_fill{}, partial{}, reject{}, throttle{};
    bool fail_pending{}, foreign_rejection{};
    explicit Exchange(Venue v) : market(v) {}
    Reply send(const Request& req) override {
        auto v = market.venue;
        const auto& path = req.path;
        if (path == market.rules_path()) return {200, std::string(rules[idx(v)])};
        if (path == market.time_path()) return {200, okx(v)
            ? R"({"code":"0","data":[{"ts":"1700000000123"}]})" : R"({"serverTime":1700000000123})"};
        if (okx(v)) {
            CHECK(header(req,"x-simulated-trading") == "1");
            if (path.starts_with("/api/v5/trade/orders-pending?"))
                return fail_pending ? Reply{503,""} : Reply{200,R"({"code":"0","data":[]})"};
            if (path == "/api/v5/account/balance") return {200,R"({"code":"0","data":[{"details":[]}]})"};
            if (path == "/api/v5/account/config") return {200,R"({"code":"0","data":[{"posMode":"net_mode","acctLv":"2"}]})"};
        } else {
            CHECK(path.find("&signature=") != std::string::npos);
            if (path.starts_with("/api/v3/account?")) return {200,R"({"canTrade":true,"balances":[]})"};
            if (path.starts_with("/fapi/v3/account?")) return {200,R"({"assets":[],"positions":[]})"};
            if (path.starts_with("/fapi/v1/positionSide/dual?")) return {200,R"({"dualSidePosition":false})"};
        }
        CHECK((req.path + req.body).find(id) != std::string::npos);
        bool cancel = req.method == "DELETE" || path == "/api/v5/trade/cancel-order";
        if (cancel) {
            ++cancels;
            if (lose_cancel) throw std::runtime_error("lost cancel");
        } else if (req.method == "POST") {
            ++places;
            if (foreign_rejection) return {200,R"({"code":"1","data":[{"clOrdId":"other","sCode":"51008"}]})"};
            if (reject) return okx(v) ? Reply{200,R"({"code":"1","data":[{"clOrdId":")"+id+R"(","sCode":"51008"}]})"}
                                      : Reply{400,R"({"code":-2010})"};
            if (throttle) return okx(v) ? Reply{200,R"({"code":"50011","data":[]})"}
                                        : Reply{429,"rate limit"};
            if (lose_place) throw std::runtime_error("lost place");
        } else {
            ++queries;
            if (fail_query) throw std::runtime_error("lost query");
        }
        std::string filled = race_fill && cancels ? "0.01" : partial ? "0.0001" : "0";
        if (okx(v)) {
            std::string row = R"({"clOrdId":")" + id + R"(","instId":")" + market.symbol + R"(","ordId":"123",)";
            if (req.method == "POST") row += R"("sCode":"0"})";
            else {
                std::string status = cancels ? (race_fill ? "filled" : "canceled") :
                    (partial ? "partially_filled" : "live");
                row += R"("state":")" + status + R"(","accFillSz":")" + filled + R"("})";
            }
            return {200, R"({"code":"0","data":[)" + row + "]}"};
        }
        std::string status = cancels ? (race_fill ? "FILLED" : "CANCELED") :
            (partial ? "PARTIALLY_FILLED" : "NEW");
        return {200, std::string(cancel && !swap(v) ? R"({"origClientOrderId":")" : R"({"clientOrderId":")")
            + id + R"(","symbol":"BTCUSDT","status":")" + status + R"(","executedQty":")" + filled + R"("})"};
    }
};

void uncorrelated_refusal() {
    Exchange transport(Venue::okx_spot);
    transport.foreign_rejection=true;
    Gateway g({transport.market, transport},keys);
    auto r=g.prepare();
    auto q=quote(transport.market.venue);
    auto o=sample_order(transport.market,r,q,ClientId(id));
    CHECK(g.place(o,q).state==State::live);
    CHECK(transport.places==1 && transport.queries==1 && !transport.cancels);
    CHECK(g.orders().active_size()==1 && !g.recovery_required());
    // A missing ID cannot authoritatively reject this placement either.
    bool ambiguous=false;
    try { parse_report(transport.market,Action::place,o,{200,R"({"code":"1","data":[{"sCode":"51008"}]})"}); }
    catch (const Refused&) { throw std::runtime_error("uncorrelated rejection"); }
    catch (const ApiError&) { ambiguous=true; }
    CHECK(ambiguous);
}

void lifecycle() {
    for (Venue v : fixture_venues) {
        for (bool throttle : {false, true}) {
            Exchange server(v);
            server.throttle = throttle;
            server.reject = !throttle;
            Gateway client({server.market, server}, keys);
            auto ruleset = client.prepare();
            auto top = quote(v);
            auto input = sample_order(server.market, ruleset, top);
            input.id = id;
            if (throttle) {
                bool stopped = false;
                try { client.cycle(input, top); } catch (const Throttled&) { stopped = true; }
                CHECK(stopped);
            } else {
                CHECK(client.cycle(input, top).state == State::rejected);
            }
            CHECK(server.places == 1 && server.queries == 0 && server.cancels == 0);
        }
        for (int scenario = 0; scenario < 5; ++scenario) {
            Exchange exchange(v);
            exchange.lose_place = scenario == 1;
            exchange.lose_cancel = scenario == 2;
            exchange.partial = scenario == 3;
            exchange.race_fill = scenario == 4;
            Gateway g({exchange.market, exchange}, keys);
            auto q = quote(v);
            auto o = sample_order(exchange.market, filters(v), q);
            if (exchange.race_fill) {
                // Set size to 0.01 only where the notional cap permits it.
                if (v != Venue::okx_swap) continue;
                o.size = decimal("0.01");
            }
            o.id = id;
            rejects([&] { g.place(o, q); });
            g.prepare();
            auto result = g.cycle(o, q);
            CHECK(result.state == (exchange.race_fill ? State::filled : State::canceled));
            CHECK(result.filled == (exchange.race_fill ? o.size : exchange.partial ? decimal("0.0001") : 0));
            CHECK(exchange.places == 1 && exchange.cancels == 1);
            CHECK(exchange.queries >= (okx(v) || exchange.lose_cancel ? 2 : 1));
            rejects([&] { g.place(o, q); });
            o.id = new_id();
            rejects([&] { g.place(o, q); });
            CHECK(exchange.places == 1);
        }
    }
    Exchange exchange(Venue::okx_spot);
    Gateway g({exchange.market, exchange}, keys);
    auto r = g.prepare();
    auto q = quote(exchange.market.venue);
    auto o = sample_order(exchange.market, r, q);
    o.id = id;
    exchange.fail_query = true;
    exchange.lose_place = true;
    CHECK(g.cycle(o, q).state == State::unknown);
    CHECK(exchange.places == 1 && exchange.cancels == 1 && exchange.queries == 6);
    CHECK(g.recovery_required());
    auto next=o;
    next.id=new_id();
    rejects([&]{g.place(next,q);});
    exchange.fail_pending=true;
    rejects([&]{g.recover();});
    CHECK(g.recovery_required() && exchange.queries==6);
    exchange.fail_pending=false;
    rejects([&]{g.recover();});
    CHECK(g.recovery_required() && exchange.queries==7);
    exchange.fail_query=false;
    int changes=0;
    g.recover([&](const auto& current){
        CHECK(current.report.state==State::canceled);
        ++changes;
    });
    CHECK(changes==1 && !g.recovery_required() && g.orders().active_size()==0);
    CHECK(exchange.places==1 && exchange.cancels==1 && exchange.queries==8);
}
} // namespace
int main() try {
    markets();
    risk();
    signatures();
    notional_model();
    lifecycle();
    uncorrelated_refusal();
    std::cout << "PASS " << checks << " checks\n";
    return 0;
} catch (const std::exception& e) {
    std::cerr << "FAIL " << e.what() << '\n';
    return 1;
}
