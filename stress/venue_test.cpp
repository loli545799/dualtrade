#include "venue.hpp"
#include <stdexcept>

using namespace lab;
void check(bool ok) {if (!ok) throw std::logic_error("mock invariant");}
int main() {
    Window two;
    two.due.resize(2);
    check(two.available(2,10));
    two.take(2,10);
    check(!two.available(1,2000000009) && two.available(2,2000000010));

    Args args(1,nullptr);
    VenueModel v(args);
    for (unsigned i=0;i<60;++i) check(!v.limit(0,false,1));
    check(v.limit(0,false,1)==50011);
    auto unknown=R"({"instId":"ETH-USDT-SWAP","clOrdId":"dt000000000000000000000001"})";
    for (unsigned i=0;i<60;++i) check(!v.limit(1,true,1));
    check(v.rest("/api/v5/trade/cancel-order",unknown).find("50011")!=View::npos);
    check(!v.limit(0,true,1));
    for (unsigned s=0;s<3;++s) for (unsigned i=0;i<15;++i) check(!v.limit(s,false,20));
    check(v.limit(0,false,2)==50011);
    check(!v.limit(3,false,20) && !v.limit(3,false,20));
    check(v.limit(3,false,2)==50061);
    check(!v.limit(3,true,2));

    unsigned acks=0,changes=0;
    auto notify=[&](unsigned,View msg,bool ack) {
        check(json::parse(msg).is_object());
        if (ack) ++acks;
        else ++changes;
    };
    VenueModel venue(args);
    venue.market(0,2,R"({"arg":{"channel":"books5","instId":"BTC-USDT-SWAP"},"data":[{"bids":[["99","1","0","1"]],"asks":[["101","1","0","1"]],"ts":"1000","seqId":1}]})",notify);
    auto& book=venue.products[0];
    check(book.book.ready());
    Resting order;
    order.buy=true;
    order.price=101*unit;
    order.size=2*unit;
    book.place(order,"fok");
    check(order.state==State::canceled && !order.filled);
    book.place(order,"ioc");
    check(order.state==State::canceled && order.filled==unit);
    order.size=unit;
    book.place(order,"fok");
    check(order.state==State::filled && order.filled==unit);

    auto place=json::parse(R"({"id":"p","op":"order","args":[{"clOrdId":"dt000000000000000000000001","side":"buy","px":"99","sz":"1","ordType":"post_only"}]})");
    auto cancel=json::parse(R"({"id":"c","op":"cancel-order","args":[{"clOrdId":"dt000000000000000000000001"}]})");
    venue.request(0,1,place,notify);
    check(book.live.size()==1 && changes==1 && acks==1);
    venue.market(0,3,R"({"arg":{"channel":"trades-all","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","tradeId":"22","px":"98","sz":"1","side":"sell","ts":"1001","source":"0"}]})",notify);
    check(book.live.empty() && changes==2 && venue.storage.front().state==State::filled);
    venue.request(0,1,cancel,notify);
    check(!venue.errors);
    venue.request(0,1,cancel,notify);
    check(venue.errors==1);
    venue.request(0,2,cancel,notify);
    check(venue.errors==1);
    venue.request(0,2,place,notify);
    check(venue.errors==2);
    auto batch=json::parse(R"({"id":"b","op":"batch-orders","args":[]})");
    batch.at("args").as_array().resize(safety::batch_size+1);
    venue.request(0,2,batch,notify);
    check(venue.errors==3);
}
