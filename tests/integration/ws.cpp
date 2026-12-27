#include "dualtrade/journal.hpp"
#include "dualtrade/ws_orders.hpp"
#include "fixtures/ws_fixture.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/json.hpp>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <sys/file.h>
#include <unistd.h>
#include <fcntl.h>

namespace {
using namespace dt;
namespace json = boost::json;
using namespace std::string_literals;
int checks = 0;
#define CHECK(x) do { ++checks; if (!(x)) throw std::runtime_error(std::string("line ") + std::to_string(__LINE__) + " " #x); } while (false)
template<class F> void rejects(F fn) {
    try { fn(); } catch (const std::exception&) { ++checks; return; }
    throw std::runtime_error("missing rejection");
}

using namespace ws_fixture;

void codec() {
    auto rules = fixtures::filters(Venue::okx_swap);
    Market m(Venue::okx_swap);
    Order o{fixtures::id, Side::sell, 46000 * unit, decimal("0.01"), true};
    rejects([&]{encode_ws_order(m, rules, Action::place, o, fixtures::stamp);});
    rules.inst_id_code = 2021032601102993;
    auto req = json::parse(encode_ws_order(m, rules, Action::place, o, fixtures::stamp));
    CHECK(req.at("expTime").as_string() == std::to_string(fixtures::stamp + 1500));
    auto& args = req.at("args").at(0);
    CHECK(args.at("instIdCode").as_int64() == rules.inst_id_code && !args.as_object().contains("instId"));
    CHECK(args.at("tdMode").as_string()=="cross" && args.at("ordType").as_string()=="post_only");
    CHECK(args.at("side").as_string()=="sell" && args.at("reduceOnly").as_bool());
    CHECK(args.at("px").as_string()=="46000" && args.at("sz").as_string()=="0.01");
    auto cancel = json::parse(encode_ws_order(m,rules,Action::cancel,o,fixtures::stamp));
    CHECK(cancel.at("op").as_string()=="cancel-order" && cancel.at("args").at(0).as_object().size()==2);
    CHECK(!cancel.as_object().contains("expTime"));
    rejects([&]{encode_ws_order(m,rules,Action::query,o,fixtures::stamp);});
    rejects([&]{encode_ws_order(Market(Venue::okx_spot),rules,Action::place,o,fixtures::stamp);});
    o.id = "bad\\\"";
    rejects([&]{encode_ws_order(m,rules,Action::cancel,o,fixtures::stamp);});
}

void routes(bool first_push) {
    Mock mock;
    Gateway gateway({mock.m,mock},fixtures::keys);
    std::vector<std::string> frames;
    auto send = [&](std::string msg){frames.emplace_back(std::move(msg));};
    rejects([&]{WsOrders invalid(gateway,send);});
    auto rules = gateway.prepare();
    WsOrders ws(gateway,send);
    auto q = fixtures::quote(mock.m.venue);
    q.exchange_ms = now_ms();
    auto o = sample_order(mock.m,rules,q);
    int acks = 0, pushes = 0;
    WsHooks hooks;
    hooks.ack = [&](auto&, const auto& ack) { ++acks; CHECK(ack.id==o.id && ack.out_us-ack.in_us==30); };
    hooks.order = [&](auto&, const auto& entry) { ++pushes; CHECK(entry.order.id==o.id); };
    rejects([&]{ws.place(o,q);});
    const auto arg = R"("arg":{"channel":"orders","instId":"BTC-USDT","instType":"SPOT"})"s;
    ws.receive(R"({"event":"subscribe",)" + arg + "}",hooks);
    CHECK(ws.ready());
    auto wrong=fixtures::quote(Venue::binance_spot);
    wrong.exchange_ms=now_ms();
    rejects([&]{ws.place(o,wrong);});
    wrong=q;
    wrong.source={};
    rejects([&]{ws.place(o,wrong);});
    CHECK(!gateway.orders().size() && !ws.outstanding() && !gateway.recovery_required());
    q.exchange_ms-=3000;
    rejects([&]{ws.place(o,q);});
    q.exchange_ms=now_ms();
    auto bad=o;
    bad.price=q.ask;
    rejects([&]{ws.place(bad,q);});
    CHECK(frames.empty());
    ws.place(o,q);
    auto body=json::parse(frames.front());
    CHECK(body.at("args").at(0).at("tdMode").as_string()=="cash");
    CHECK(body.at("id").as_string()=="p"+std::string(o.id));
    rejects([&]{ws.place(o,q);});
    rejects([&]{ws.place(sample_order(mock.m,rules,q),q);});
    CHECK(ws.outstanding()==1 && frames.size()==1);
    auto ack=[&](bool cancel,std::string_view key,std::string code="0"){
        std::string id(key);
        return R"({"id":")"s + (cancel?"c":"p")+std::string(o.id)+R"(","op":")"+(cancel?"cancel-order":"order")+
            R"(","code":"0","inTime":"123","outTime":"153","data":[{"clOrdId":")"+id+
            R"(","ordId":"321","sCode":")"+code+R"("}]})";
    };
    auto push=[&](std::string state){
        return "{"+arg+R"(,"data":[{"instId":"BTC-USDT","clOrdId":")"+std::string(o.id)+
            R"(","side":"buy","sz":")"+format(o.size)+R"(","px":")"+format(o.price)+R"(","state":")"+
            state+R"(","accFillSz":"0","uTime":"1700000000000"}]})";
    };
    rejects([&]{ws.receive(ack(false,"other"),hooks);});
    rejects([&]{ws.receive(ack(false,"other","51008"),hooks);});
    CHECK(gateway.orders().at(o.id).report.state==State::unknown);
    bool limit_event=false;
    try{ws.receive(R"({"event":"error","code":"50011"})",hooks);}catch(const Throttled&){limit_event=true;}
    CHECK(limit_event && ws.outstanding()==1 && gateway.recovery_required());
    bool throttled=false;
    try{ws.receive(ack(false,o.id,"50011"),hooks);}catch(const Throttled&){throttled=true;}
    CHECK(throttled && !acks && ws.outstanding()==1);
    if (!first_push) ws.receive(ack(false,o.id),hooks);
    ws.receive(push("live"),hooks);
    CHECK(gateway.orders().at(o.id).report.state==State::live);
    ws.cancel(o.id);
    rejects([&]{ws.cancel(o.id);});
    rejects([&]{ws.receive(ack(true,o.id,"51000"),hooks);});
    CHECK(gateway.orders().at(o.id).report.state==State::live);
    CHECK(ws.outstanding()==(first_push?2:1));
    if(first_push) {
        ws.receive(ack(true,o.id),hooks);
        CHECK(gateway.orders().at(o.id).report.state==State::live);
        ws.receive(ack(false,o.id),hooks);
    }
    ws.receive(push("canceled"),hooks);
    if(!first_push) ws.receive(ack(true,o.id),hooks);
    ws.receive(ack(true,o.id),hooks);
    ws.receive(push("live"),hooks);
    CHECK(ws.outstanding()==0 && frames.size()==2 && acks==2 && pushes==2);
    CHECK(gateway.orders().at(o.id).report.state==State::canceled);
    CHECK(gateway.cancel(o).state==State::canceled && mock.reads==3);
    rejects([&]{ws.cancel(o.id);});
}

void submission_failure(bool disconnect) {
    Mock mock;
    Gateway gateway({mock.m,mock},fixtures::keys);
    auto rules=gateway.prepare();
    WsOrders ws(gateway,[disconnect](std::string){
        if (disconnect) throw std::runtime_error("write failed");
    });
    auto q=fixtures::quote(mock.m.venue);
    q.exchange_ms=now_ms();
    auto o=sample_order(mock.m,rules,q);
    WsHooks hooks;
    ws.receive(R"({"event":"subscribe","arg":{"channel":"orders","instId":"BTC-USDT","instType":"SPOT"}})",hooks);
    if (disconnect) {
        rejects([&]{ws.place(o,q);});
        CHECK(gateway.recovery_required() && !ws.ready());
        CHECK(gateway.orders().at(o.id).report.state==State::unknown);
        CHECK(ws.outstanding()==1 && gateway.orders().active().size()==1 && mock.reads==3);
        rejects([&]{ws.place(o,q);});
        return;
    }
    ws.place(o,q);
    auto reply=R"({"id":"p)"s+std::string(o.id)+R"(","op":"order","code":"1","data":[{"clOrdId":")"+std::string(o.id)+
        R"(","sCode":"51008"}]})";
    bool rejected=false;
    try{ws.receive(reply,hooks);}catch(const Refused&){rejected=true;}
    CHECK(rejected && ws.outstanding()==0 && gateway.orders().at(o.id).report.state==State::rejected);
    CHECK(gateway.cancel(o).state==State::rejected && mock.reads==3);
}

void decimal_codec() {
    auto rules = fixtures::filters(Venue::okx_swap);
    rules.inst_id_code = INT64_MAX;
    Market market(Venue::okx_swap);
    WsOrderCodec encoder(market, rules);
    WsFrame msg;
    auto reference = [](Fixed n) {
        auto s = std::to_string(n / unit);
        if (auto rem = n % unit) {
            s += '.';
            s += std::to_string(unit+rem).substr(1);
            while (s.back() == '0') s.pop_back();
        }
        return s;
    };
    std::mt19937_64 random(42);
    const Fixed limits[]{1,10,1000,unit-1,unit,unit+1,unit+10,INT64_MAX};
    for (unsigned i=0; i<2048; ++i) {
        auto n = i < std::size(limits) ? limits[i] : Fixed(random()%INT64_MAX)+1;
        Order o{fixtures::id, Side::sell, n, INT64_MAX-n+1, true};
        encoder.encode(msg,Action::place,o,fixtures::stamp+i);
        auto expected = R"({"id":"p)" +std::string(o.id) + R"(","op":"order","expTime":")" +
            std::to_string(fixtures::stamp+i+1500) +
            R"(","args":[{"instIdCode":9223372036854775807,"clOrdId":")" +std::string(o.id) +
            R"(","tdMode":"cross","side":"sell","ordType":"post_only","px":")" +
            reference(n) + R"(","sz":")" + reference(o.size) + R"(","reduceOnly":true}]})";
        CHECK(std::string_view(msg.data(), msg.size())==expected);
        CHECK(format(n)==reference(n) && decimal(format(n))==n);
    }
}

void delayed_writer() {
    WsWriteQueue queue(2);
    rejects([&]{queue.pop();});
    rejects([&]{queue.front();});
    rejects([&]{queue.push([](auto& s){ s="incomplete"; throw ApiError("abort"); });});
    CHECK(queue.empty());
    Mock mock;
    Gateway g({mock.m,mock}, fixtures::keys);
    auto rules = g.prepare();
    int wakes = 0;
    WsOrders ws(g, queue, [&](bool idle){ wakes+=idle; });
    ws.receive(subscribe(mock.m), {});
    auto ids=seed(g,4);
    ws.cancel(ids[0]);
    auto first=queue.front();
    auto saved=std::string(first);
    ws.cancel(ids[1]);
    CHECK(first==saved && wakes==1 && queue.size()==2);
    auto q=fixtures::quote(mock.m.venue);
    q.exchange_ms=now_ms();
    auto o=sample_order(mock.m,rules,q);
    rejects([&]{ws.place(o,q);});
    CHECK(ws.outstanding()==2 && !g.orders().find(o.id) && !g.recovery_required());
    queue.pop();
    auto second=queue.front();
    ws.place(o,q);
    CHECK(queue.size()==2 && queue.front()==second && second.find(ids[1])!=second.npos);
    queue.pop();
    CHECK(queue.front().data()==first.data() && queue.front().find(o.id)!=first.npos);
    queue.pop();
    ws.cancel(ids[2]);
    CHECK(wakes==2 && queue.size()==1 && ws.outstanding()==4);
    mock.instrument=4;
    g.prepare();
    rejects([&]{ws.cancel(ids[3]);});
    CHECK(queue.size()==1 && ws.outstanding()==4);
}

// Emulate asynchronous completions on one executor. Deliver ACKs before
// releasing each write buffer, and refill from the ACK callback itself.
void async_burst() {
    boost::asio::io_context context;
    Mock mock;
    Gateway g({mock.m,mock}, fixtures::keys);
    g.prepare();
    auto keys=seed(g,32);
    WsWriteQueue queue;
    std::function<void()> write_next;
    unsigned kicks=0, completed=0, sent=0;
    constexpr unsigned total=4096;
    WsOrders ws(g, queue, [&](bool idle){ if (idle) { ++kicks; write_next(); } });
    WsHooks hooks;
    hooks.ack=[&](auto& router,const WsAck& ack){
        CHECK(ack.id==keys[completed%keys.size()]);
        ++completed;
        if (sent<total) {
            router.cancel(keys[sent++%keys.size()]);
            CHECK(queue.size()==33 && router.outstanding()==32);
        }
    };
    ws.receive(subscribe(mock.m),hooks);
    write_next=[&]{
        const auto frame=queue.front();
        const std::string original(frame);
        boost::asio::post(context, [&,frame,original]{
            const auto& id=keys[completed%keys.size()];
            CHECK(frame.find(id)!=frame.npos && frame==original);
            ws.receive(single_reply(id),hooks);
            CHECK(frame==original && queue.front().data()==frame.data());
            queue.pop();
            if (!queue.empty()) write_next();
        });
    };
    for (auto& id:keys) { ws.cancel(id); ++sent; }
    CHECK(context.run()==total);
    CHECK(kicks==1 && completed==total && !ws.outstanding() && queue.empty());
    CHECK(!g.recovery_required() && g.orders().active_size()==32);
}

void nested_batch() {
    Mock mock;
    Gateway g({mock.m,mock}, fixtures::keys);
    g.prepare();
    auto keys=seed(g,4);
    std::array<std::string_view,2> first{keys[0],keys[1]},second{keys[2],keys[3]};
    WsOrders ws(g,[](auto){});
    WsHooks hooks;
    std::vector<WsAck> observed;
    hooks.ack=[&](auto& router, const WsAck& ack){
        if (ack.id==keys[0]) {
            router.cancel_batch(second);
            router.receive(batch_reply("b2",second),hooks);
        }
        observed.push_back(ack);
    };
    ws.receive(subscribe(mock.m),hooks);
    ws.cancel_batch(first);
    auto big=json::parse(batch_reply("b1",first));
    big.as_object()["msg"]=std::string(65536,'x');
    ws.receive(json::serialize(big),hooks);
    CHECK(!ws.outstanding() && observed.size()==4);
    CHECK(observed[0].id==keys[2] && observed[1].id==keys[3]);
    CHECK(observed[2].id==keys[0] && observed[3].id==keys[1]);

    ws.cancel_batch(first);
    auto failure=json::parse(batch_reply("b3",first));
    failure.at("code")="1";
    for (auto& reply:failure.at("data").as_array()) reply.at("sCode")="51000";
    unsigned refused=0;
    hooks.cancel_error=[&](auto&,std::string_view id,std::int64_t code){
        CHECK(g.recovery_required() && code==51000 && id==first.at(refused));
        ++refused;
    };
    bool caught=false;
    try { ws.receive(json::serialize(failure),hooks); } catch(const Refused&) { caught=true; }
    CHECK(caught && refused==2 && !ws.outstanding() && g.orders().active_size()==4 && observed.size()==4);
}

void batch_success(Venue v) {
    Mock mock(v);
    mock.instrument=INT64_MAX;
    Gateway g({mock.m,mock}, fixtures::keys);
    g.prepare();
    auto keys=seed(g,35);
    std::vector<std::string_view> ids(keys.begin(),keys.begin()+20);
    std::vector<std::string> wire,acks;
    WsOrders ws(g,[&](auto msg){ wire.push_back(std::move(msg)); });
    WsHooks hooks;
    hooks.ack=[&](auto&,const auto& ack){
        CHECK(ack.action==Action::cancel && ack.out_us-ack.in_us==30);
        acks.push_back(ack.id);
    };
    ws.receive(subscribe(mock.m),hooks);
    rejects([&]{ws.cancel_batch({});});
    rejects([&]{ws.cancel_batch(std::span(ids).first(1));});
    ids.push_back(keys[20]);
    rejects([&]{ws.cancel_batch(ids);});
    ids.pop_back();
    ids.back()=ids.front();
    rejects([&]{ws.cancel_batch(ids);});
    ids.back()=fixtures::id;
    rejects([&]{ws.cancel_batch(ids);});
    g.orders().apply(g.orders().at(keys.back()).order,{State::canceled,0});
    ids.back()=keys.back();
    rejects([&]{ws.cancel_batch(ids);});
    ids.back()=keys[19];
    CHECK(ws.outstanding()==0 && wire.empty());
    ws.cancel(keys[20]);
    const auto deadline=ws.next_deadline();
    ids.back()=keys[20];
    rejects([&]{ws.cancel_batch(ids);});
    ids.back()=keys[19];
    ws.cancel_batch(ids);
    auto request=json::parse(wire.at(1));
    CHECK(request.at("id").as_string()=="b1" && request.at("op").as_string()=="batch-cancel-orders");
    auto& args=request.at("args").as_array();
    CHECK(args.size()==20 && wire.at(1).size()<=2048);
    for (std::size_t i=0;i<args.size();++i) {
        CHECK(std::string_view(args[i].at("clOrdId").as_string())==ids[i]);
        CHECK(args[i].at("instIdCode").as_int64()==INT64_MAX);
    }
    rejects([&]{ws.cancel(keys[0]);});
    rejects([&]{ws.cancel_batch(ids);});
    ws.receive(single_reply(keys[0]),hooks); // delayed single cannot finish a batch slot
    CHECK(ws.outstanding()==21 && acks.empty() && wire.size()==2 && deadline==ws.next_deadline());
    g.orders().apply(g.orders().at(keys[0]).order,{State::filled,unit});
    auto reply=batch_reply("b1",ids);
    ws.receive(reply,hooks);
    CHECK(ws.outstanding()==1 && ws.next_deadline()==deadline && acks.size()==20);
    CHECK(std::equal(acks.begin(),acks.end(),ids.begin()));
    CHECK(g.orders().at(keys[0]).report.state==State::filled && g.orders().active_size()==33);
    ws.cancel_batch(std::span(ids).subspan(1,2));
    ws.receive(reply,hooks);
    CHECK(ws.outstanding()==3 && acks.size()==20);
    ws.receive(single_reply(keys[20]),hooks);
    ws.receive(batch_reply("b2",std::span(ids).subspan(1,2)),hooks);
    CHECK(!ws.outstanding() && ws.next_deadline()==Clock::time_point::max() && acks.size()==23);
    for (int i=20;i<33;++i) ws.cancel(keys[i]);
    ids[0]=keys[33];
    rejects([&]{ws.cancel_batch(ids);});
    CHECK(ws.outstanding()==13 && !g.recovery_required());
}

void batch_failures() {
    Mock mock;
    Gateway g({mock.m,mock}, fixtures::keys);
    g.prepare();
    auto keys=seed(g,4);
    std::vector<std::string_view> ids(keys.begin(),keys.begin()+3);
    WsOrders ws(g,[](auto){});
    int accepted=0,errors=0;
    WsHooks hooks;
    hooks.ack=[&](auto&,const auto& ack){
        CHECK(ack.id==keys[0] && g.recovery_required());
        ++accepted;
    };
    hooks.cancel_error=[&](auto&,std::string_view id,std::int64_t code){
        CHECK((id==keys[2] && code==51000) || (id==keys[1] && code==50011));
        ++errors;
    };
    ws.receive(subscribe(mock.m),hooks);
    ws.cancel_batch(ids);
    auto sample=json::parse(batch_reply("b1",ids));
    for (unsigned i=0; i<7; ++i) {
        auto bad=sample;
        auto& data=bad.at("data").as_array();
        if (i==0) data.pop_back();
        if (i==1) data[2]=data[0];
        if (i==2) data[2].at("clOrdId")=keys[3];
        if (i==3) data[2].at("ordId")="";
        if (i==4) bad.at("code")="2";
        if (i==5) bad.at("op")="cancel-order";
        if (i==6) { data.clear(); bad.at("code")="60013"; }
        rejects([&]{ws.receive(json::serialize(bad),hooks);});
        CHECK(!accepted && !errors && ws.outstanding()==3 && g.recovery_required());
    }
    sample.at("code")="2";
    sample.at("data").at(0).at("sCode")="51000";
    sample.at("data").at(1).at("sCode")="50011";
    bool throttle=false;
    try { ws.receive(json::serialize(sample),hooks); } catch (const Throttled&) { throttle=true; }
    CHECK(throttle && errors==2 && accepted==1 && !ws.outstanding() && g.orders().active_size()==4);
    ws.receive(json::serialize(sample),hooks);
    CHECK(errors==2 && accepted==1);
    WsOrders broken(g,[](auto){throw ApiError("write failed");});
    broken.receive(subscribe(mock.m),hooks);
    rejects([&]{broken.cancel_batch(ids);});
    CHECK(broken.outstanding()==3 && !broken.ready() && g.recovery_required());
}

void journal() {
    namespace fs=std::filesystem;
    auto temp=fs::temp_directory_path()/("dualtrade-"+new_id());
    fs::create_directory(temp);
    auto file=temp/"demo.journal";
    Market m(Venue::okx_spot);
    Journal log(m,file);
    rejects([&]{log.reserve(0);});
    rejects([&]{log.reserve(257);});
    auto ids=log.reserve(2);
    CHECK(ids.size()==2 && ids[0]!=ids[1]);
    std::ifstream in(file);
    std::string line;
    for (auto& id:ids) {
        CHECK(std::getline(in,line) && line.ends_with("okx-spot BTC "+id+" reserved 0"));
    }
    log.record(ids[0],"canceled");
    CHECK(std::getline(in,line) && line.ends_with(ids[0]+" canceled 0"));
    rejects([&]{log.record(ids[1],"bad\nentry");});
    fs::create_symlink(file,temp/"link");
    rejects([&]{Journal(m,temp/"link").reserve(1);});
    rejects([&]{Journal(m,temp/"missing"/"x").reserve(1);});
    const auto bytes=fs::file_size(file);
    // A dead or stalled writer cannot hold up the trading thread.
    int fd=::open(file.c_str(),O_RDONLY|O_CLOEXEC);
    CHECK(fd>=0 && !::flock(fd,LOCK_EX|LOCK_NB));
    rejects([&]{ log.record(ids[0],"live"); });
    rejects([&]{ log.unresolved(); });
    ::close(fd);
    rejects([&]{ log.record(ids[0],"typo"); });
    rejects([&]{ log.record(ids[0],"filled",0); });
    CHECK(fs::file_size(file)==bytes);
    { std::ofstream tail(file,std::ios::app); tail<<"broken"; }
    rejects([&]{ log.reserve(1); });
    CHECK(fs::file_size(file)==bytes+6);
    fs::permissions(file,fs::perms::others_read,fs::perm_options::add);
    rejects([&]{log.reserve(1);});
    fs::remove(temp/"link");
    fs::remove(file);
    fs::remove(temp);
}
} // namespace
int main() try {
    codec();
    decimal_codec();
    delayed_writer();
    async_burst();
    nested_batch();
    batch_success(Venue::okx_spot);
    batch_success(Venue::okx_swap);
    batch_failures();
    routes(true);
    routes(false);
    submission_failure(false);
    submission_failure(true);
    journal();
    std::cout<<"PASS "<<checks<<" WS and journal checks\n";
} catch (const std::exception& e) {
    std::cerr<<e.what()<<'\n';
    return 1;
}
