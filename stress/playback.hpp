#pragma once
#include "common.hpp"
#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <random>

namespace lab {
using Ns=std::int64_t;
struct Frame {
    Ns time;
    std::uint64_t seq;
    unsigned symbol,channel,size;
    std::string payload;
    std::size_t ts{},number{},end{};
};
class Playback {
    struct Lane {
        std::size_t index{};
        unsigned cycle{};
        Ns due{};
    } lanes[2];
    std::vector<Frame> frames_;
    Ns period_{},offset_,jitter_;
    unsigned every_;
    double speed_;
    std::minstd_rand rng_{42};
    std::array<char,max_frame+32> buffer_;
    void schedule(Lane& l,bool second) {
        if (l.index==frames_.size()) {
            if (!speed_) {l.due=INT64_MAX;return;}
            ++l.cycle;
            l.index=0;
        }
        auto& f=frames_[l.index];
        auto elapsed=f.time+l.cycle*period_;
        auto at=speed_ ? Ns(elapsed/speed_) : 0;
        if (at>=duration || (!speed_ && l.cycle)) {l.due=INT64_MAX;return;}
        if (second) at+=offset_+std::uniform_int_distribution<Ns>(-jitter_,jitter_)(rng_);
        l.due=std::max(l.due,at);
    }
public:
    Ns duration;
    unsigned dropped{};
    Playback(Args& args) {
        std::ifstream file(std::string(args.get("--tape")),std::ios::binary);
        auto depth=args.get("--depth","five");
        auto speed=args.get("--speed","1");
        if (depth!="five" && depth!="delta") throw std::invalid_argument("depth");
        speed_=0;
        if (speed!="max") {
            auto [p,ec]=std::from_chars(speed.begin(),speed.end(),speed_);
            if (p!=speed.end() || ec!=std::errc{} || !(speed_>0 && speed_<=1000))
                throw std::invalid_argument("speed");
        }
        offset_=args.num("--offset-us",0,1000000)*1000LL;
        jitter_=args.num("--jitter-us",0,1000000)*1000LL;
        every_=args.num("--drop-every",0,10000000);
        duration=args.num("--seconds",30,600,1)*1000000000LL;
        file.exceptions(std::ios::badbit|std::ios::failbit);
        file.read(reinterpret_cast<char*>(&period_),8);
        if (period_<=0 || period_>600000000000LL || (depth=="delta" && speed_*duration>period_))
            throw std::invalid_argument("invalid period or delta wrap");
        while (file.peek()!=EOF) {
            Frame f{};
            file.read(reinterpret_cast<char*>(&f.time),8);
            file.read(reinterpret_cast<char*>(&f.seq),8);
            file.read(reinterpret_cast<char*>(&f.symbol),4);
            file.read(reinterpret_cast<char*>(&f.channel),4);
            file.read(reinterpret_cast<char*>(&f.size),4);
            if (f.symbol>=8 || f.channel>3 || f.size>max_frame || f.time<0 || f.time>=period_ ||
                (!frames_.empty() && f.time<frames_.back().time)) throw std::invalid_argument("corrupt tape");
            f.payload.resize(f.size);
            file.read(f.payload.data(),f.size);
            if (f.channel==(depth=="five"?1u:2u)) continue;
            if (f.channel==0) {
                auto pos=f.payload.find("\"ts\":\"");
                if (pos==View::npos || pos+19>f.size) throw std::invalid_argument("missing BBO time");
                f.ts=pos+6;
            }
            if (f.channel!=1) {
                auto key=f.channel==3 ? View("\"tradeId\":\"") : View("\"seqId\":");
                auto pos=f.payload.find(key);
                if (pos==View::npos) throw std::invalid_argument("missing sequence");
                f.number=pos+key.size();
                f.end=f.payload.find_first_not_of("0123456789",f.number);
                if (f.end==View::npos || f.end<=f.number || f.number<f.ts)
                    throw std::invalid_argument("invalid sequence");
            }
            frames_.emplace_back(std::move(f));
        }
        if (frames_.empty()) throw std::invalid_argument("empty tape");
        schedule(lanes[0],false);
        schedule(lanes[1],true);
    }
    std::size_t capacity() const {
        return 2*frames_.size()*std::max(1.,std::ceil(speed_*duration/period_));
    }
    bool done() const {return lanes[0].due==INT64_MAX && lanes[1].due==INT64_MAX;}
    Ns next() const {
        return done() && speed_ ? duration : std::min(lanes[0].due,lanes[1].due);
    }
    void emit(auto&& send) {
        unsigned i=lanes[1].due<lanes[0].due ||
            (lanes[1].due==lanes[0].due && lanes[1].index<lanes[0].index);
        auto& l=lanes[i];
        auto& f=frames_[l.index];
        if (i && every_ && (l.index+1)%every_==0) ++dropped;
        else {
            auto seq=f.seq+l.cycle*10000000000000ULL;
            View raw=f.payload;
            auto p=buffer_.data();
            if (l.cycle) {
                std::memcpy(p,raw.data(),f.number);
                auto tail=std::to_chars(p+f.number,p+buffer_.size(),seq).ptr;
                std::memcpy(tail,raw.data()+f.end,raw.size()-f.end);
                raw={p,std::size_t(tail-p)+raw.size()-f.end};
            }
            if (!f.channel) {
                if (!l.cycle) std::memcpy(p,raw.data(),raw.size());
                auto ms=std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count();
                std::to_chars(p+f.ts,p+f.ts+13,ms);
                raw={p,raw.size()};
            }
            send(f,i,seq,raw);
        }
        ++l.index;
        schedule(l,i);
    }
};
} // namespace lab
