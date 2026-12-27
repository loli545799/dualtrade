#pragma once
#include "common.hpp"
#include "adapters/okx/books5.hpp"
#include "adapters/wire.hpp"
#include <boost/unordered/unordered_flat_map.hpp>
#include <iostream>

// Load model, not a queue-position or self-trade simulator.
namespace lab {
using namespace dt;
using wire::text;
using Buffer=boost::static_string<16384>;
struct Window {
    std::vector<std::int64_t> due;
    unsigned head{};
    bool available(unsigned n,std::int64_t at) const noexcept {
        return n<=due.size() && due[(head+n-1)%due.size()]<=at;
    }
    void take(unsigned n,std::int64_t at) noexcept {
        while (n--) {
            due[head]=at+std::chrono::duration_cast<std::chrono::nanoseconds>(safety::period).count();
            head=(head+1)%due.size();
        }
    }
};
struct Resting {
    unsigned symbol{},generation{};
    ClientId id{};
    Fixed price{},size{},filled{};
    bool buy{};
    State state=State::live;
    std::int64_t time{};
    boost::static_string<32> px,sz;
};
struct Product {
    Market market;
    DepthBook book;
    TradeTape tape;
    Window limit[2][2];
    std::vector<Resting*> live;
    Fixed position{};
    Product(View base,unsigned factor):market(Venue::okx_swap,std::string(base)),book(market),tape(market) {
        for (auto& action:limit) {
            action[0].due.resize(safety::single*factor);
            action[1].due.resize(safety::batch*factor);
        }
        live.reserve(500);
    }
    void finish(Resting& o,Fixed qty) {
        o.time=now_ms();
        o.state=qty==o.size ? State::filled : State::canceled;
        o.filled=qty;
        position+=o.buy ? qty : -qty;
        std::erase(live,&o);
    }
    void place(Resting& o,View type) {
        if (type=="ioc" || type=="fok") {
            auto side=book.levels(o.buy ? Side::sell : Side::buy);
            Fixed qty=0;
            for (auto& l:side.first(std::min<std::size_t>(5,side.size()))) {
                if (o.buy ? l.price>o.price : l.price<o.price) break;
                qty+=std::min(o.size-qty,l.size);
            }
            finish(o,type=="fok" && qty<o.size ? 0 : qty);
        } else live.push_back(&o);
    }
};
inline void number(Buffer& out,std::int64_t n) {
    char buf[32];
    auto end=std::to_chars(buf,buf+sizeof buf,n).ptr;
    out.append(buf,end-buf);
}
struct Arrival {std::int64_t time; unsigned symbol,cancel,count,code;};
static_assert(sizeof(Arrival)==24);
struct VenueModel {
    unsigned factor,pool,cut,partial,forced;
    bool duplicate,deliberate;
    unsigned delay;
    std::vector<Product> products;
    Window account;
    std::vector<Resting> storage;
    boost::unordered_flat_map<View,Resting*> orders;
    unsigned errors{},rate{},subaccount{},placements{},cancels{},faults{},batches{};
    Log<Arrival> arrivals;
    BookPacket packet{};
    explicit VenueModel(Args& a):factor(a.num("--factor",1,100,1)),pool(a.num("--pool",4096,65536,1)),
        cut(a.num("--cut",0,1000000)),partial(a.num("--partial",0,1000000)),
        forced(a.num("--reject",0,1000000)),duplicate(a.num("--duplicate",0,1)),
        deliberate(a.num("--overload",0,1)),delay(a.num("--delay-us",0,1000000)),arrivals(24*pool) {
        account.due.resize(1000*factor);
        products.reserve(8);
        for (auto b:bases) products.emplace_back(b,factor);
        orders.reserve(8*pool);
        storage.reserve(8*pool);
    }
    unsigned limit(unsigned s,bool cancel,unsigned n) {
        auto& p=products[s];
        auto& bucket=p.limit[cancel][n>1];
        auto t=ns();
        unsigned code=0;
        if (!bucket.available(n,t) || (!cancel && p.live.size()+n>500) ||
            (!cancel && forced && placements+n>=forced)) {
            ++rate;
            code=50011;
            if (forced && placements+n>=forced) {forced=0;++faults;}
        } else if (!cancel && !account.available(n,t)) {
            ++subaccount;
            code=50061;
        } else {
            if (!cancel) account.take(n,t);
            bucket.take(n,t);
        }
        arrivals.push({t,s,cancel,n,code});
        return code;
    }
    static void row(Buffer& out,const Product& p,const Resting& o) {
        out+=R"({"instId":")"; out+=p.market.symbol;
        out+=R"(","clOrdId":")";out+=o.id;
        out+=R"(","ordId":")";out+=o.id;
        out+=R"(","side":")";out+=o.buy?"buy":"sell";
        out+=R"(","px":")";out+=o.px;
        out+=R"(","sz":")";out+=o.sz;
        out+=R"(","state":")";out+=name(o.state);
        out+=R"(","accFillSz":")";out+=format(o.filled);
        out+=R"(","avgPx":")";if (o.filled) out+=o.px;
        out+=R"(","fee":"0","feeCcy":"USDT","uTime":")";number(out,o.time);
        out+=R"("})";
    }
    void push(const Resting& o,auto& notify) {
        auto& p=products[o.symbol];
        Buffer msg=R"({"arg":{"channel":"orders","instType":"SWAP","instId":")";
        msg+=p.market.symbol;
        msg+=R"("},"data":[)";
        row(msg,p,o);
        msg+="]}";
        notify(o.symbol,msg,false);
        if (duplicate) {notify(o.symbol,msg,false);++faults;}
    }
    void market(unsigned s,unsigned c,View data,auto& notify) {
        auto& p=products[s];
        if (c==3) {
            std::span<const Trade> trades;
            if (p.tape.try_apply(data,trades)!=WireStatus::ok) {++errors;return;}
            for (auto& t:trades) for (auto i=p.live.size();i>0;--i) {
                auto& o=*p.live[i-1];
                if (o.buy ? t.price<o.price : t.price>o.price) {
                    p.finish(o,o.size);
                    push(o,notify);
                }
            }
        } else if (c==1 || c==2) {
            auto at=Timer::now();
            auto ok=c==1 ? decode_book(p.market,data,packet,at) : scan::five(p.market,data,packet,at);
            if (ok!=WireStatus::ok) {++errors;return;}
            auto result=p.book.try_levels(packet.view(p.market));
            if (result==BookEvent::malformed || result==BookEvent::gap) ++errors;
        }
    }
    Resting* find(View id) const {
        auto it=orders.find(id);
        return it==orders.end() ? nullptr : it->second;
    }
    void request(unsigned s,unsigned generation,const json::value& root,auto& notify) {
        auto op=text(root,"op");
        bool cancel=op=="cancel-order" || op=="batch-cancel-orders";
        auto args=wire::array(root,"args");
        if ((!cancel && op!="order" && op!="batch-orders") || !args || args->empty() ||
            args->size()>safety::batch_size || (args->size()>1 && !op.starts_with("batch-"))) {
            ++errors;return;
        }
        auto n=unsigned(args->size());
        if (n>1) ++batches;
        auto code=limit(s,cancel,n);
        bool inject=!cancel && n>1 && partial && placements+n>=partial;
        if (inject) {partial=0;++faults;}
        auto& p=products[s];
        Buffer ack=R"({"id":")";
        ack+=text(root,"id");ack+=R"(","op":")";ack+=op;
        ack+=R"(","code":")";ack+=code?"1":inject?"2":"0";ack+=R"(","data":[)";
        std::array<Resting*,safety::batch_size> changes{};
        unsigned i=0;
        for (auto& arg:*args) {
            auto id=text(arg,"clOrdId");
            auto* o=find(id);
            // Partial correlated refusal is synthetic, not a verified venue scenario.
            auto status=inject && i==1 ? 51008u : code;
            if (cancel) {
                ++cancels;
                if (!o || o->symbol!=s || o->generation==generation) {++errors;return;}
                o->generation=generation;
                if (!status && o->state==State::live) p.finish(*o,0);
            } else {
                ++placements;
                if (o || storage.size()==storage.capacity() || id.size()!=26) {++errors;return;}
                o=&storage.emplace_back();
                o->symbol=s;o->id=id;o->time=now_ms();
                orders.emplace(View(o->id),o);
                o->px=text(arg,"px");o->sz=text(arg,"sz");
                o->buy=text(arg,"side")=="buy";
                if (!wire::amount(o->px,o->price) || !wire::amount(o->sz,o->size)) {++errors;return;}
                if (!status) p.place(*o,text(arg,"ordType"));
                else o->state=State::rejected;
            }
            if (i) ack+=',';
            ack+=R"({"clOrdId":")";ack+=id;ack+=R"(","ordId":")";ack+=id;
            ack+=R"(","sCode":")";number(ack,status);ack+=R"("})";
            changes[i++]=status ? nullptr : o;
        }
        ack+="]}";
        notify(s,ack,true);
        for (auto o:changes) if (o) push(*o,notify);
    }
    std::string rest(View path,View body);
    bool report() const {
        arrivals.save("orders.bin");
        unsigned live=0;
        for (auto& p:products) live+=p.live.size();
        bool ok=!errors && !arrivals.lost && (deliberate || (!rate && !subaccount));
        std::cout<<(ok?"PASS":"FAIL")<<" invariants errors="<<errors<<" 50011="<<rate
            <<" 50061="<<subaccount<<" places="<<placements<<" cancels="<<cancels<<" batches="<<batches
            <<" faults="<<faults<<" active="<<live<<" arrival_loss="<<arrivals.lost<<'\n';
        return ok;
    }
};
} // namespace lab
