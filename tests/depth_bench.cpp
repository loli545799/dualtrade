#include "dualtrade/depth.hpp"
#include <algorithm>
#include <iostream>

namespace {
using namespace dt;
std::string rows(int first, int count, int quantity) {
    std::string result;
    for (int i=0; i<count; ++i) {
        if (i) result+=',';
        result+=R"([")"+std::to_string(first-i)+R"(",")"+std::to_string(quantity)+R"(","0","1"])";
    }
    return result;
}

std::string frame(int from, int to, const std::string& bids) {
    const auto head=R"({"arg":{"channel":"books","instId":"BTC-USDT"},"action":")";
    return std::string(head)+(from<0 ? "snapshot" : "update")+R"(","data":[{"ts":"1","prevSeqId":)"
        +std::to_string(from)+R"(,"seqId":)"+std::to_string(to)+R"(,"bids":[)"+bids+R"(],"asks":[)"
        +(from<0 ? rows(20000,1,1) : "")+"]}]}";
}

void run(int width) {
    DepthBook book(Market{Venue::okx_spot});
    book.apply(frame(-1,1,rows(10000,400,1)));
    // Replace the first width levels, then restore them. Reuse two immutable
    // frames with matching predecessor links, including a downward seq reset.
    const std::string a=frame(1,2,width ? rows(10000+width,width,1)+","+rows(10000,width,0) : rows(10000,1,2));
    const std::string b=frame(2,1,width ? rows(10000+width,width,0)+","+rows(10000,width,1) : rows(10000,1,1));
    const unsigned count=width ? 3000 : 60000;
    std::vector<std::int64_t> times;
    times.reserve(count);
    std::uint64_t hash{};
    for (unsigned i=0; i<count+100; ++i) {
        const auto& input=i%2 ? b : a;
        const auto start=Clock::now();
        book.apply(input);
        const auto end=Clock::now();
        if (i>=100) times.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(end-start).count());
        const auto bids=book.levels(Side::buy);
        if (bids.size()!=400 || bids.front().price!=(10000+(i%2 ? 0 : width))*unit ||
            bids.front().size!=(!width && !(i%2) ? 2 : 1)*unit || bids.back().price!=9601*unit)
            throw std::runtime_error("depth result mismatch");
        hash=hash*31+bids.front().price+bids.front().size;
    }
    std::sort(times.begin(),times.end());
    std::cout<<"DEPTH rows="<<(width ? width*2 : 1)<<" frames="<<count<<" hash="<<hash
             <<" p50_ns="<<times[count/2-1]<<" p99_ns="<<times[count*99/100-1]<<'\n';
}
}
int main() try {
    for (int width:{0,16,64,128}) run(width);
} catch (const std::exception& e) {
    std::cerr<<e.what()<<'\n';
    return 1;
}
