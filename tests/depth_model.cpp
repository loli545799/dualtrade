#include "dualtrade/depth.hpp"
#include <algorithm>
#include <array>
#include <iostream>
#include <map>
#include <numeric>
#include <random>

namespace {
using namespace dt;
using Rows=std::vector<std::pair<int,int>>;
// The map key is distance from the midpoint. Smaller keys are better on both sides.
using Model=std::map<int,std::pair<int,unsigned>>;
int price(int distance, bool bid) { return 10000+(bid ? -distance : distance); }

std::string wire(const Rows& rows, bool bid) {
    std::string data="[";
    for (const auto& [distance,qty]:rows) {
        if (data.size()>1) data+=',';
        data+=R"([")"+std::to_string(price(distance,bid))+R"(",")"+std::to_string(qty)
            +R"(","0",")"+std::to_string(qty*3)+R"("])";
    }
    return data+"]";
}

std::string frame(int seq, const Rows& bids, const Rows& asks) {
    std::string result=R"({"arg":{"channel":"books","instId":"BTC-USDT"},"action":")";
    return result+(seq ? "update" : "snapshot")+R"(","data":[{"ts":"1","prevSeqId":)"
        +std::to_string(seq-1)+R"(,"seqId":)"+std::to_string(seq)+R"(,"bids":)"+wire(bids,true)
        +R"(,"asks":)"+wire(asks,false)+"}]}";
}

void compare(const DepthBook& book, Side side, Model& ref, const Rows& changes) {
    for (const auto& [d,q]:changes) {
        if (q) ref[d]={q,q*3};
        else ref.erase(d);
    }
    while (ref.size()>400) ref.erase(std::prev(ref.end()));
    const auto actual=book.levels(side);
    if (actual.size()!=ref.size()) throw std::runtime_error("size mismatch");
    std::size_t i=0;
    for (const auto& [d,expected]:ref) {
        const auto& level=actual[i++];
        if (level.price!=price(d,side==Side::buy)*unit || level.size!=expected.first*unit ||
            level.orders!=expected.second || book.size_at(side,level.price)!=level.size)
            throw std::runtime_error("depth differs from reference at seq "+std::to_string(book.sequence()));
    }
}

void invalid(DepthBook& book, const std::string& input) {
    try { book.apply(input); }
    catch (const std::exception&) {
        if (!book.ready() && book.levels(Side::buy).empty() && book.levels(Side::sell).empty()) return;
        throw std::runtime_error("invalid frame left a partial book");
    }
    throw std::runtime_error("invalid frame was accepted");
}
}

int main() try {
    DepthBook book(Market{Venue::okx_spot});
    Model bids,asks;
    std::mt19937 random(2048);
    std::array<int,800> indices{};
    std::iota(indices.begin(),indices.end(),1);
    auto generate=[&](int seq) {
        constexpr std::array<int,9> widths{1,8,31,32,33,128,256,400,800};
        std::shuffle(indices.begin(),indices.end(),random);
        Rows changes;
        const auto n=seq ? widths[random()%widths.size()] : 400;
        for (int i=0; i<n; ++i) changes.emplace_back(indices[i],seq ? random()%5 : 1);
        if (seq%4) std::sort(changes.begin(),changes.end());
        if (seq && n>=32 && seq%7==0) {
            changes[n-2]={changes.front().first,0};
            changes[n-1]={changes.front().first,8};
        }
        return changes;
    };
    for (int seq=0; seq<=1000; ++seq) {
        const auto b=generate(seq), a=generate(seq);
        book.apply(frame(seq,b,a));
        compare(book,Side::buy,bids,b);
        compare(book,Side::sell,asks,a);
    }
    Rows rows;
    for (int i=1; i<=800; ++i) rows.emplace_back(i,1);
    rows.back().second=-1;
    invalid(book,frame(1001,{{1,7}},rows)); // malformed last row past visible depth
    rows.back()=rows.front();
    invalid(book,frame(0,rows,{{1,1}}));    // duplicate snapshot price
    rows.emplace_back(801,1);
    book.apply(frame(0,{{1,1}},{{1,1}}));
    invalid(book,frame(1,rows,{}));         // over the per-side bound
    std::cout<<"PASS depth seed=2048 updates=1000 both sides, duplicates, late invalid rows\n";
} catch (const std::exception& e) {
    std::cerr<<e.what()<<'\n';
    return 1;
}
