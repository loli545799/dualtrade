// Third exchange example. No network transport, production registry entry or real keys.
#include "dualtrade/builtin.hpp"
#include "dualtrade/gateway.hpp"
#include "dualtrade/journal.hpp"
#include "dualtrade/matching.hpp"
#include "infra/network/reconnect.hpp"
#include <filesystem>
#include <fstream>
#include <iostream>

namespace {
using namespace dt;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("line "+std::to_string(__LINE__)+" " #x); } while(false)
template<class E=std::exception, class F> void rejects(F fn) {
    try { fn(); } catch (const E&) { return; }
    throw std::runtime_error("missing exception");
}

struct Fixture {
    static constexpr ExchangeTraits traits{Venue{100},"fixture-spot","rest.invalid","ws.invalid",
        "DT_FIXTURE_",false,false,"text/plain"};
    static std::string symbol(std::string_view base, const ExchangeTraits&) {
        return std::string(base)+"-USDT"; // Deliberately collides with OKX spot.
    }
    static std::string path(const Market& m, Endpoint ep) {
        switch (ep) {
            case Endpoint::time: return "/clock";
            case Endpoint::rules: return "/limits/"+m.symbol;
            case Endpoint::quote: return "/top/"+m.symbol;
            case Endpoint::websocket: return "/stream";
            case Endpoint::subscription: return "sub "+m.symbol;
        }
        throw ApiError("unsupported path");
    }
    static std::int64_t time(std::string_view s) { return s=="tick" ? now_ms() : 0; }
    static Rules rules(const Market&, std::string_view s) {
        if (s!="fixed") return {};
        return {unit,unit,unit,10*unit};
    }
    static Quote quote(const Market& m, std::string_view s) {
        if (s!=m.symbol) throw ApiError("wrong fixture symbol");
        return {10*unit,11*unit,2*unit,unit,45};
    }
    static std::optional<Quote> frame(const Market& m, std::string_view s) {
        if (s=="idle") return {};
        if (s=="crossed") return Quote{10*unit,9*unit,unit,unit};
        return quote(m,s);
    }
    static Request sign(const Market&, const Keys& keys, Action action, const Order& o, std::int64_t) {
        if (keys.key!="fixture") throw ApiError("unexpected fixture identity");
        switch (action) {
            case Action::account: return Request("/account");
            case Action::place: return Request("/new","POST",std::string(o.id));
            case Action::query: return Request("/status/"+std::string(o.id));
            case Action::cancel: return Request("/close","POST",std::string(o.id));
            default: throw ApiError("unsupported operation");
        }
    }
    static Report report(const Market&, Action, const Order& o, const Reply& r) {
        if (r.status==429) throw Throttled("fixture throttled");
        if (r.status==200 && r.body=="open "+std::string(o.id)) return {State::live,0};
        if (r.status==200 && r.body=="closed "+std::string(o.id)) return {State::canceled,0};
        throw ApiError("invalid fixture report");
    }
    static void account(const Market&, Action, const Reply& r) {
        if (r.status!=200 || r.body!="ready") throw ApiError("account disabled");
    }
    static AccountSnapshot snapshot(const Market&, const Reply&, const Reply*) { return {}; }
};
static_assert(ExchangeAdapter<Fixture>);
struct MissingAccount : Fixture { static void account() {} };
static_assert(!ExchangeAdapter<MissingAccount>);
using Registry=ExchangeRegistry<BinanceSpot,BinanceUm,OkxSpot,OkxSwap,Fixture>;

struct Wire final : Transport {
    int submitted{}, canceled{}, reads{};
    bool throttle{}, unavailable{}, bad_account{};
    const ExchangeOps* bound_exchange() const noexcept override { return &exchange_ops<Fixture>; }
    Reply send(const Request& r) override {
        if (r.path=="/clock") return {200,"tick"};
        if (r.path=="/limits/BTC-USDT") return {200,"fixed"};
        if (r.path=="/top/BTC-USDT") return {200,"BTC-USDT"};
        if (r.path=="/account") return {200,bad_account ? "disabled" : "ready"};
        if (r.path=="/new" && r.method=="POST") {
            ++submitted;
            if (throttle) return {429,""};
            return {200,"open "+r.body};
        }
        if (r.path.starts_with("/status/") && r.method=="GET") {
            ++reads;
            if (unavailable) throw ApiError("query unavailable");
            return {200,"open "+r.path.substr(8)};
        }
        if (r.path=="/close" && r.method=="POST") {
            ++canceled;
            return {200,"closed "+r.body};
        }
        throw std::logic_error("unrecognized request");
    }
};

void registry_test() {
    const auto m=Registry::make("fixture-spot");
    CHECK(m.venue==Venue{100} && m.host()=="rest.invalid" && m.ws_path()=="/stream");
    CHECK(m.subscription()=="sub BTC-USDT" && m.ws_host()=="ws.invalid");
    rejects([&]{ Exchanges::make("fixture-spot"); });
    rejects([&]{ Market invalid(Venue{100}); });
    rejects([&]{ Registry::make("fixture-spot","BTC/USDT"); });
    rejects([&]{ Exchanges::visit(m,[]<class>(){}); });
    int selected=0;
    Registry::visit(m,[&]<class A>() {
        CHECK((std::same_as<A,Fixture>));
        CHECK(decode_frame<A>(m,m.symbol)->sequence==45);
        ++selected;
    });
    CHECK(selected==1 && !parse_frame(m,"idle") && parse_frame(m,m.symbol)->bid==10*unit);
    rejects([&]{ parse_frame(m,"crossed"); });
    rejects([&]{ parse_rules(m,"invalid"); });
    rejects([&]{ server_time(m,"invalid"); });
    rejects([&]{ sign(m,{"fixture","test",""},Action::pending,{},now_ms()); });
    Wire wire;
    rejects([&]{ PublicApi wrong(Market(Venue::okx_spot),wire); });
    PublicApi api(m,wire);
    Gateway g(api,{"fixture","test",""});
    wire.bad_account=true;
    rejects<ApiError>([&]{ g.prepare(); });
    wire.bad_account=false;
    g.prepare();
    CHECK(g.preparation_current(Clock::now()));
    CHECK(!g.preparation_current(Clock::now()+std::chrono::minutes(4)));
    const auto q=api.quote();
    Order order{new_id(),Side::buy,10*unit,unit};
    auto wrong=q;
    wrong.source=Market(Venue::okx_spot).key(); // identical wire symbol, different registry entry
    rejects<ApiError>([&]{g.place(order,wrong);});
    wrong.source=Registry::make("fixture-spot","ETH").key();
    rejects<ApiError>([&]{g.place(order,wrong);});
    CHECK(!wire.submitted && !g.orders().size());
    CHECK(g.cycle(order,q).state==State::canceled);
    CHECK(wire.submitted==1 && wire.reads==1 && wire.canceled==1);
    CHECK(g.orders().active_size()==0);
    rejects<ApiError>([&]{ g.sync_orders({}); });

    Gateway paused(api,{"fixture","test",""});
    paused.prepare();
    wire.throttle=true;
    rejects<Throttled>([&]{ paused.place(order,q); });
    CHECK(paused.recovery_required());
    wire.unavailable=true;
    rejects<ApiError>([&]{ paused.recover(); });
    paused.prepare();
    CHECK(paused.recovery_required());
    auto other=order;
    other.id=new_id();
    rejects<ApiError>([&]{ paused.place(other,q); });
    CHECK(wire.submitted==2);
    wire.unavailable=false;
    int updates=0;
    paused.recover([&](const ManagedOrder& entry) {
        CHECK(entry.report.state==State::live && paused.recovery_required());
        rejects<ApiError>([&]{ paused.recover(); });
        ++updates;
    });
    CHECK(updates==1 && !paused.recovery_required() && wire.submitted==2);
    CHECK(paused.cancel(order).state==State::canceled);
}

struct AccountWire final : Transport {
    Market market;
    explicit AccountWire(Venue v) : market(v) {}
    bool invalid_position{};
    int position_calls{};
    Reply send(const Request& r) override {
        CHECK(r.method=="GET");
        const auto& p=r.path;
        if (p==market.time_path()) return {200,okx(market) ?
            R"({"code":"0","data":[{"ts":"1700000000123"}]})" : R"({"serverTime":1700000000123})"};
        if (p.starts_with("/api/v3/account?"))
            return {200,R"({"canTrade":true,"balances":[{"asset":"USDT","free":"1.234567891","locked":"2"}]})"};
        if (p.starts_with("/fapi/v3/account?"))
            return {200,R"({"assets":[{"asset":"USDT","walletBalance":"3","availableBalance":"1.234567891"}],
                "positions":[{"symbol":"ETHUSDT","positionSide":"BOTH","positionAmt":"7"},
                             {"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"-1.2"}]})"};
        if (p.starts_with("/fapi/v1/positionSide/dual?")) return {200,R"({"dualSidePosition":false})"};
        if (p=="/api/v5/account/balance")
            return {200,R"({"code":"0","data":[{"details":[{"ccy":"USDT","cashBal":"3","availBal":"1.234567891"}]}]})"};
        if (p=="/api/v5/account/config")
            return {200,R"({"code":"0","data":[{"posMode":"net_mode","acctLv":"2"}]})"};
        if (p=="/api/v5/account/positions?instId=BTC-USDT-SWAP") {
            ++position_calls;
            bool simulated=false;
            for (auto& [k,v]:r.headers) if (k=="x-simulated-trading" && v=="1") simulated=true;
            CHECK(simulated);
            if (invalid_position)
                return {200,R"({"code":"0","data":[{"instId":"ETH-USDT-SWAP","instType":"SWAP","posSide":"net","pos":"2"}]})"};
            return {200,R"({"code":"0","data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","posSide":"net","pos":"-1.2"}]})"};
        }
        throw std::logic_error("unexpected account API");
    }
};

void accounts() {
    for (auto v:{Venue::binance_spot,Venue::binance_um,Venue::okx_spot,Venue::okx_swap}) {
        AccountWire wire(v);
        Gateway gateway({wire.market,wire},{"fake","test","pass"});
        auto snapshot=gateway.account_snapshot();
        CHECK(snapshot.started<=snapshot.completed && snapshot.balances.size()==1);
        const auto& b=snapshot.balances.front();
        CHECK(b.asset=="USDT" && b.available=="1.234567891");
        if (v==Venue::binance_spot) { CHECK(b.locked=="2" && !b.wallet); }
        else { CHECK(b.wallet=="3" && !b.locked); }
        CHECK(wire.position_calls==(v==Venue::okx_swap));
        CHECK(snapshot.positions.size()==(swap(v) ? 1u : 0u));
        if (swap(v)) {
            const auto& p=snapshot.positions.front();
            CHECK(p.symbol==wire.market.symbol && p.quantity=="-1.2");
            CHECK(p.unit==(okx(v) ? PositionUnit::contracts : PositionUnit::base));
        }
        if (v==Venue::okx_swap) {
            wire.invalid_position=true;
            rejects([&]{ gateway.account_snapshot(); });
        }
    }
    rejects([&] {
        auto market=Market(Venue::binance_spot);
        market.adapter().snapshot(market,{200,R"({"balances":[{"asset":"USDT","free":"NaN","locked":"0"}]})"},nullptr);
    });
}

void restart_test() {
    namespace fs=std::filesystem;
    auto dir=fs::temp_directory_path()/("fixture-"+new_id());
    CHECK(fs::create_directory(dir));
    const auto path=dir/"synthetic.journal";
    const auto m=Registry::make("fixture-spot");
    Journal journal(m,path);
    auto ids=journal.reserve(5);
    journal.record(ids[0],"unused");
    journal.record(ids[1],"intent");
    journal.record(ids[2],"accepted");
    journal.record(ids[2],"canceled");
    journal.record(ids[3],"unknown");
    Journal other(Market(Venue::okx_spot),path);
    other.record(new_id(),"live");
    CHECK(journal.unresolved().size()==3 && other.unresolved().size()==1);
    const auto bytes=fs::file_size(path);
    Wire wire;
    Gateway g({m,wire},{"fixture","test",""});
    rejects<ApiError>([&]{ g.restore(other); });
    CHECK(g.recovery_required() && wire.reads==0);
    rejects<ApiError>([&]{ g.recover(); });
    wire.unavailable=true;
    rejects<ApiError>([&]{ g.restore(journal); });
    CHECK(g.recovery_required() && wire.reads==1 && g.orders().active_size()==3);
    wire.unavailable=false;
    int changed=0;
    CHECK(g.restore(journal,[&](const auto&){++changed;})==3);
    CHECK(changed==3 && !g.recovery_required() && wire.reads==4);
    CHECK(!g.orders().find(ids[0]) && !g.orders().find(ids[2]));
    CHECK(g.orders().at(ids[4]).report.state==State::live);
    CHECK(!wire.submitted && !wire.canceled && fs::file_size(path)==bytes);
    fs::create_symlink(path,dir/"link");
    rejects([&]{ Journal(m,dir/"link").unresolved(); });
    journal.record(ids[1],"partial",unit);
    Gateway restarted({m,wire},{"fixture","test",""});
    rejects<ApiError>([&]{ restarted.restore(journal); }); // peer returned a stale zero fill
    CHECK(restarted.recovery_required());
    std::ofstream(path,std::ios::app)<<"uncommitted";
    const auto reads=wire.reads;
    rejects([&]{ g.restore(journal); });
    CHECK(g.recovery_required() && wire.reads==reads && !wire.submitted && !wire.canceled);
    fs::remove(dir/"link");
    fs::remove(path);
    fs::remove(dir);
}

void depth_test() {
    const auto m=Registry::make("fixture-spot");
    const Market other(Venue::okx_spot);
    CHECK(m.symbol==other.symbol && !m.same_instrument(other));
    DepthBook book(m), foreign(other);
    const std::array bids{Level{10*unit,unit,1}}, asks{Level{11*unit,unit,1}};
    auto snap=[&](const Market& market) {
        return BookUpdate{market,true,-1,7,1000,bids,asks,Clock::now()};
    };
    rejects([&]{ book.apply("pong"); });
    CHECK(book.apply_levels(snap(m))==BookEvent::snapshot);
    foreign.apply_levels(snap(other));
    MatchingEngine engine(m,Fixture::rules(m,"fixed"));
    engine.on_book(book,BookEvent::snapshot);
    Order o{new_id(),Side::buy,10*unit,unit};
    engine.post(book,o,1001);
    rejects([&]{ engine.on_book(foreign,BookEvent::snapshot); });
    CHECK(engine.orders().active_size()==1);
    const std::array changes{Level{9*unit,unit,2}};
    engine.on_book(book,book.apply_levels({m,false,7,8,1002,changes,{},Clock::now()}));
    engine.on_trade({1,1003,Side::sell,10*unit,2*unit});
    CHECK(engine.orders().at(o.id).report.state==State::filled);
    rejects<SequenceGap>([&]{ book.apply_levels({m,false,7,9,1004,{},{},Clock::now()}); });
    CHECK(!book.ready());
    rejects([&]{ book.apply_levels(snap(other)); });
    const std::array invalid{Level{10*unit,-unit,1}};
    book.apply_levels(snap(m));
    rejects([&]{ book.apply_levels({m,false,7,8,1010,invalid,{},Clock::now()}); });
    CHECK(!book.ready());

    int attempts=0, resets=0, waits=0;
    FeedHandler hooks{{},{},[&]{ CHECK(!book.ready()); ++resets; engine.disconnect(); }};
    auto gap=[&] {
        CHECK(!book.ready());
        ++attempts;
        engine.on_book(book,book.apply_levels(snap(m)));
        engine.post(book,{new_id(),Side::buy,10*unit,unit},1001);
        throw SequenceGap("lost link");
    };
    auto wait=[&](unsigned n){ CHECK(n==unsigned(waits)); ++waits; };
    rejects<SequenceGap>([&]{ run_feed(book,hooks,2,gap,wait); });
    CHECK(attempts==3 && resets==3 && waits==2 && engine.orders().active_size()==0);
    rejects<ApiError>([&]{ run_feed(book,hooks,2,[]{ throw ApiError("permanent"); },wait); });
    CHECK(resets==4 && waits==2);
    run_feed(book,hooks,2,[&]{ book.apply_levels(snap(m)); },wait);
    CHECK(book.ready() && resets==4 && waits==2);
    CHECK(retry_delay(0,0).count()==125 && retry_delay(0,125).count()==250);
    CHECK(retry_delay(100,2000).count()==4000);
}
} // namespace

int main() try {
    registry_test();
    accounts();
    restart_test();
    depth_test();
    std::cout<<"PASS third adapter, transport isolation, recovery, shared depth and matching, retry budget\n";
} catch (const std::exception& e) {
    std::cerr<<e.what()<<'\n';
    return 1;
}
