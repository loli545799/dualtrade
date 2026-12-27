#include "adapters/okx/close_session.hpp"
#include "fixtures/ws_fixture.hpp"
#include <iostream>

namespace {
using namespace dt;
using namespace dt::okstream;
namespace json=boost::json;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("close assertion line "+std::to_string(__LINE__)); } while(false)

enum class Case { gap, already_canceled, filled, cancel_limit, query_limit, ws_limit,
                  missing, timeout, terminal, ambiguous_ws, lost_write, stale_fill, clock_http_limit, clock_api_limit,
                  partial_limit, partial_close };

struct Fake : ws_fixture::Mock {
    Case mode;
    int posts{},queries{},clock_reads{};
    Fixed qty{};
    explicit Fake(Case c):mode(c){}
    Reply send(const Request& req) override {
        if (req.method=="POST") {
            CHECK(req.path=="/api/v5/trade/cancel-order");
            auto data=json::parse(req.body);
            CHECK(data.at("clOrdId").as_string()==fixtures::id && data.at("instId").as_string()==m.symbol);
            CHECK(++posts==1);
            if (mode==Case::cancel_limit || mode==Case::partial_limit) return {429,"{}"};
            if (mode==Case::lost_write) throw ApiError("disconnect after POST");
            if (mode==Case::already_canceled || mode==Case::filled || mode==Case::missing)
                return {200,R"({"code":"1","data":[{"sCode":"51400"}]})"};
            return {200,R"({"code":"0","data":[)"+ws_fixture::row(fixtures::id)+"]}"};
        }
        CHECK(req.method=="GET");
        if (req.path==m.time_path() && ++clock_reads>1) {
            if (mode==Case::clock_http_limit) return {429,"{}"};
            if (mode==Case::clock_api_limit) return {200,R"({"code":"50011","data":[]})"};
        }
        if (req.path.starts_with("/api/v5/trade/orders-pending"))
            return {200,R"({"code":"0","data":[]})"};
        if (!req.path.starts_with("/api/v5/trade/order?")) return Mock::send(req);
        ++queries;
        CHECK(req.path.ends_with(fixtures::id));
        if (mode==Case::query_limit) return {429,"{}"};
        if (mode==Case::missing) return {200,R"({"code":"51603","data":[]})"};
        bool filled=mode==Case::filled;
        bool partial=mode==Case::partial_limit || mode==Case::partial_close;
        auto state=filled ? "filled" : partial && queries==1 ? "partially_filled" : "canceled";
        return {200,json::serialize(json::object{{"code","0"},{"data",json::array{
            json::object{{"instId",m.symbol},{"clOrdId",fixtures::id},{"state",state},
                         {"accFillSz",format(filled ? qty : partial ? 1 : 0)}}}}})};
    }
};

void close_at(Case mode) {
    Fake api(mode);
    Gateway g({api.m,api},fixtures::keys);
    auto rules=g.prepare();
    ProcessRisk risk;
    RiskLane lane(risk);
    DemoCycle cycle(g,lane,0,ClientId(fixtures::id));
    unsigned placed=0,canceled=0;
    WsOrders ws(g,[&](std::string frame){
        auto op=json::parse(frame).at("op").as_string();
        if (op=="order") ++placed;
        else {CHECK(op=="cancel-order"); ++canceled;}
    });
    ws.receive(ws_fixture::subscribe(api.m),{});
    auto batch=cycle.gate.subscribed();
    batch.read(api.m,fixtures::keys,0,api);
    CHECK(cycle.gate.complete(batch));
    auto q=fixtures::quote(api.m.venue);
    q.exchange_ms=now_ms()+g.clock_offset();
    CHECK(cycle.quote(ws,q));
    const auto order=g.orders().at(fixtures::id).order;
    api.qty=order.size;
    auto initial=risk.charged();
    CHECK(initial==gross(order.price,order.size,rules.contract));
    auto state=mode==Case::terminal ? State::canceled : mode==Case::stale_fill ? State::partial : State::live;
    g.orders().apply(order,{state,mode==Case::stale_fill ? 1 : 0});
    std::exception_ptr reason=std::make_exception_ptr(SequenceGap("injected market gap"));
    if (mode==Case::timeout) reason={};
    if (mode==Case::ws_limit) reason=std::make_exception_ptr(Throttled("injected private limit"));
    const bool in_flight=mode==Case::ambiguous_ws || mode==Case::partial_limit || mode==Case::partial_close;
    if (in_flight) {
        CHECK(api.qty>1);
        cycle.reconcile(ws);
        CHECK(canceled==1);
        auto reply=json::parse(ws_fixture::single_reply(fixtures::id));
        reply.as_object()["code"]="1";
        reply.at("data").at(0).as_object()["sCode"]="51400";
        try {ws.receive(json::serialize(reply),{});CHECK(false);}
        catch (const CancelUnconfirmed&){reason=std::current_exception();}
        CHECK(cancel_uncertain(reason));
    }
    Context ctx;
    Group group(ctx,api.m);
    asio::thread_pool pool(1);
    SessionClose cleanup;
    const auto owner=std::this_thread::get_id();
    cleanup.attach(group,cycle,pool,[&](const CloseOrder& plan) {
        CHECK(std::this_thread::get_id()!=owner);
        return SessionClose::run(plan,{api.m,api},fixtures::keys);
    });
    group.stop(reason);
    group.stop();
    CHECK(!cycle.stop());
    CHECK(!cycle.quote(ws,q));
    pool.join();
    auto error=cleanup.finish(cycle);
    CHECK(!cleanup.finish(cycle));
    CHECK(placed==1 && canceled==unsigned(in_flight));
    const auto report=g.orders().at(fixtures::id).report;
    if (mode==Case::partial_limit || mode==Case::partial_close) {
        // The first GET saw a fill after the WS error. Keep it even
        // when the subsequent POST was throttled instead of confirmed.
        CHECK(api.posts==1 && report.filled==1);
        if (mode==Case::partial_limit) {
            CHECK(throttled(error) && api.queries==1 && report.state==State::partial);
            CHECK(!cycle.closed() && risk.charged()==initial);
        } else {
            CHECK(!error && api.queries==2 && report.state==State::canceled);
            CHECK(cycle.closed() && risk.charged()==gross(order.price,1,rules.contract));
        }
        return;
    }
    if (mode==Case::clock_http_limit || mode==Case::clock_api_limit) {
        CHECK(throttled(error) && api.clock_reads==2 && !api.posts && !api.queries);
        CHECK(!cycle.closed() && risk.charged()==initial);
        return;
    }
    if (mode==Case::ws_limit || mode==Case::cancel_limit || mode==Case::query_limit) {
        CHECK(throttled(error ? error : reason));
        CHECK(api.posts==int(mode!=Case::ws_limit) && api.queries==int(mode==Case::query_limit));
        CHECK(!cycle.closed() && risk.charged()==initial);
        return;
    }
    if (error) std::rethrow_exception(error);
    if (mode==Case::missing || mode==Case::stale_fill) {
        CHECK(!cycle.closed() && api.posts==1 && api.queries==3 && risk.charged()==initial);
        CHECK(report.filled==(mode==Case::stale_fill ? 1 : 0));
        return;
    }
    CHECK(api.posts==int(mode!=Case::terminal && mode!=Case::ambiguous_ws));
    CHECK(api.queries==int(mode!=Case::terminal));
    CHECK(cycle.closed() && report.state==(mode==Case::filled ? State::filled : State::canceled));
    CHECK(risk.charged()==(mode==Case::filled ? initial : 0));
}
}

int main(){
    {
        std::array<CloseOrder,3> plans{};
        auto now=Clock::time_point{};
        unsigned attempts=0,closed=0;
        SessionClose::drain(plans,true,[&](const CloseOrder& plan) {
            if (++attempts==1 || attempts==4) throw Throttled("retry");
            CHECK(attempts==3 || plan.check_first);
            return SessionClose::Result{{State::canceled,0},{}};
        },[&](auto d){now+=d;},[&]{return now;},[&](auto&,auto result){
            closed+=terminal(result.report.state);
        });
        CHECK(closed==3 && attempts==5 && now==Clock::time_point{}+std::chrono::seconds(6));
        unsigned unresolved=0;
        SessionClose::drain(plans,true,[&](auto&) -> SessionClose::Result {throw Throttled("stop");},
            [&](auto d){now+=d;},[&]{return now;},[&](auto&,auto r){unresolved+=!terminal(r.report.state);});
        CHECK(unresolved==3 && now<=Clock::time_point{}+std::chrono::seconds(16));
    }
    struct Limited : Transport {
        int calls{};
        Reply send(const Request&) override {
            ++calls;
            return {200,R"({"code":"50011","data":[]})"};
        }
    } http;
    Reconcile sync;
    sync.active.emplace_back(fixtures::id);
    try {
        sync.read(Market(Venue::okx_spot),fixtures::keys,0,http);
        CHECK(false);
    } catch (const Throttled&) {CHECK(http.calls==1);}
    for (auto mode:{Case::gap,Case::already_canceled,Case::filled,Case::cancel_limit,Case::query_limit,
                   Case::ws_limit,Case::missing,Case::timeout,Case::terminal,Case::ambiguous_ws,
                   Case::lost_write,Case::stale_fill,Case::clock_http_limit,Case::clock_api_limit,
                   Case::partial_limit,Case::partial_close}) close_at(mode);
    std::cout<<"PASS 16 offline stop cases, bounded REST cancel and authoritative terminal state\n";
}
