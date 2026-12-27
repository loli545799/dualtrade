#include "market/twin.hpp"
#include "fixtures/fixtures.hpp"
#include "fixtures/count_allocations.hpp"
#include <iostream>
using namespace dt;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("twin assertion line "+std::to_string(__LINE__)); } while(false)
int main(){
    using namespace std::chrono_literals;
    Market m(Venue::okx_spot);
    Twin<Quote> bbo(2);
    std::vector<std::uint64_t> received;
    received.reserve(32);
    auto emit=[&](const Quote& q,auto){received.push_back(q.sequence);return true;};
    auto t=Clock::now();
    auto frame=[&](unsigned i,unsigned seq){
        auto raw=std::string(fixtures::okx_frame);
        raw.replace(raw.find("345044271"),9,std::to_string(seq));
        Quote q;
        CHECK(try_quote(m,raw,q)==WireStatus::ok);
        t+=1us;
        return bbo.accept(i,q.sequence,{},false,t,q,emit);
    };
    CHECK(frame(0,10)==Merge::more && frame(1,10)==Merge::more);
    frame(0,12);
    frame(0,13);
    CHECK((received==std::vector<std::uint64_t>{10,12,13}));
    frame(1,11);
    frame(1,12);
    frame(1,12);
    frame(1,13);
    frame(1,18);
    frame(0,17);
    CHECK(bbo.drop(0,emit)==Merge::more);
    frame(1,21);
    frame(0,19);
    frame(0,22);
    CHECK((received==std::vector<std::uint64_t>{10,12,13,18,21,22}));
    CHECK(bbo.stats.pairs==3 && bbo.stats.wins[0]==3);
    CHECK(bbo.drop(0,emit)==Merge::more && bbo.drop(1,emit)==Merge::gap);
    frame(0,2);
    CHECK(received.back()==2);
    CHECK(!bbo.buffered());
    Twin<Quote> latest(2);
    received.clear();
    for (auto [i,seq]:{std::pair{0,10},std::pair{1,10},std::pair{0,23},std::pair{1,15},std::pair{1,23}}) {
        Quote q;
        q.sequence=seq;
        latest.accept(i,q.sequence,{},false,Clock::now(),q,emit);
    }
    CHECK(!latest.buffered() && (received==std::vector<std::uint64_t>{10,23}));
    // The callback argument is the original arrival, even for a queued
    // frame. Inspect the virtual clock at actual invocation to detect stalls.
    auto publish_at=[]<typename T>(Twin<T>& merge) {
        auto now=Clock::time_point{}+1s;
        const auto start=now;
        Clock::time_point published{};
        auto feed=[&](unsigned source,unsigned seq) {
            auto publish=[&](const auto&,auto arrival) {
                if (arrival==start+2ms) published=now;
                return true;
            };
            CHECK(merge.accept(source,seq,{},false,now,T{},publish)==Merge::more);
            now+=1ms;
        };
        feed(0,10); feed(1,10);
        feed(0,30); feed(1,30);
        return published-start;
    };
    Twin<Quote> snapshots(2);
    Twin<Trade> ordered(2);
    CHECK(publish_at(snapshots)==2ms && snapshots.buffered()==0);
    CHECK(publish_at(ordered)==3ms && ordered.buffered()==1);
    Twin<Trade> prints(2);
    received.clear();
    auto print=[&](unsigned src,unsigned seq){
        Trade trade{};
        trade.id=seq;
        prints.accept(src,seq,{},false,t,trade,[&](const Trade& row,auto) {
            received.push_back(row.id);
            return true;
        });
    };
    print(0,10); print(1,10); print(0,12); print(0,13);
    CHECK(received.size()==1);
    print(1,11); print(1,12); print(1,13);
    CHECK((received==std::vector<std::uint64_t>{10,11,12,13}));
    Twin<BookPacket,4> books(2);
    DepthBook book(m);
    BookPacket packet{};
    received.clear();
    auto consume=[&](auto& data,auto){
        auto status=book.try_levels(data.view(m));
        CHECK(status==BookEvent::snapshot || status==BookEvent::change);
        received.push_back(book.sequence());
        return true;
    };
    auto update=[&](unsigned i,int prev,int seq) {
        std::string raw=std::string(R"({"arg":{"channel":"books","instId":"BTC-USDT"},"action":")")+
            (prev==-1?"snapshot":"update")+R"(","data":[{"prevSeqId":)"+std::to_string(prev)+
            R"(,"seqId":)"+std::to_string(seq)+R"(,"ts":"10","bids":[["9","2","0","1"]],"asks":[["11","1","0","1"]]}]})";
        CHECK(decode_book(m,raw,packet,Clock::now())==WireStatus::ok);
        return books.accept(i,seq,prev<0?std::nullopt:std::optional<std::uint64_t>(prev),
                            packet.snapshot,packet.received,packet,consume);
    };
    update(0,-1,4);
    update(1,-1,4);
    CHECK(update(0,9,12)==Merge::more && received.size()==1);
    CHECK(update(1,4,9)==Merge::more);
    CHECK(update(1,9,12)==Merge::more);
    CHECK(books.drop(1,consume)==Merge::more);
    update(0,12,17);
    update(1,-1,15);
    CHECK((received==std::vector<std::uint64_t>{4,9,12,17}));
    CHECK(update(0,18,22)==Merge::more);
    CHECK(update(1,18,22)==Merge::gap);
    Twin<Quote> epoch(2);
    unsigned accepted=0;
    auto push=[&](unsigned src,unsigned seq,int ts) {
        Quote q{};
        q.exchange_ms=ts;
        epoch.accept(src,seq,{},false,Clock::now(),q,[&](auto&,auto){++accepted;return true;});
    };
    push(0,100,100);
    push(1,1,101); push(0,1,101); push(1,2,102);
    CHECK(!epoch.epochs() && accepted==1);
    push(0,3,103); push(1,101,100); push(0,4,104);
    CHECK(epoch.epochs()==1 && accepted==3);
    Twin<Quote> fast(2);
    Count hot;
    count(hot,[&]{
        for (unsigned i=1;i<4000;i+=2) {
            for (auto source:{0,1}) {
                auto result=fast.accept(source,i,{},false,Clock::now(),Quote{},[](auto&,auto){return true;});
                CHECK(result==Merge::more);
            }
        }
    });
    CHECK(!hot.calls && fast.stats.pairs==2000);
    std::cout<<"PASS dual BBO and books overlap, missing links, reconnect, gap, zero allocations\n";
}
