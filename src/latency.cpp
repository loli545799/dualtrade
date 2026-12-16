#include "dualtrade/latency.hpp"
#include <algorithm>
#include <ostream>
namespace dt {
void LatencyLog::print(std::ostream& out,std::string_view symbol) const {
    using namespace std::chrono;
    auto segment=[&](std::string_view name,auto from,auto to){
        std::vector<std::int64_t> samples;
        for (auto& t:ring_) {
            if (t.*from==Clock::time_point{} || t.*to==Clock::time_point{}) continue;
            samples.push_back(duration_cast<nanoseconds>(t.*to-t.*from).count());
        }
        if (samples.empty()) return;
        std::sort(samples.begin(),samples.end());
        auto q=[&](unsigned p){return samples[(samples.size()*p-1)/1000];};
        out<<"TICK "<<symbol<<" segment="<<name<<" n="<<samples.size()<<" total="<<count_
           <<" p50_ns="<<q(500)<<" p99_ns="<<q(990)<<" p999_ns="<<q(999)
           <<" max_ns="<<samples.back()<<'\n';
    };
    segment("t0-t1",&Tick::read,&Tick::parsed);
    segment("t1-t2",&Tick::parsed,&Tick::decision);
    segment("t0-t2",&Tick::read,&Tick::decision);
    segment("t2-t2b",&Tick::decision,&Tick::queued);
    segment("t2b-t2c",&Tick::queued,&Tick::initiated);
    segment("t2c-t3",&Tick::initiated,&Tick::written);
    segment("t2-t3",&Tick::decision,&Tick::written);
    segment("t0-t3",&Tick::read,&Tick::written);
}
} // namespace dt
