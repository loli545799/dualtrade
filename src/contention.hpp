#pragma once
#include "histogram.hpp"
#include "dualtrade/market.hpp"

namespace dt::profile {
// Shared by all instruments on one executor. A second frame, including a
// duplicate, ends adjacency. This is an exposure bound, not a kernel timestamp.
struct FrameWindow {
    Clock::time_point end=Clock::now();
    Clock::duration cost{};
    bool depth{};
    void finish(Clock::time_point read,Clock::time_point done,bool book) noexcept {
        end=done;
        cost=done-read;
        depth=book;
    }
};

struct Contention {
    using Ns=std::chrono::nanoseconds;
    static constexpr auto adjacent=std::chrono::microseconds(10);
    Histogram<> upper,bytes,depth;
    std::uint64_t quotes{},after_depth{};
    void quote(const FrameWindow& prior,Clock::time_point read) noexcept {
        ++quotes;
        if (!prior.depth) return;
        ++after_depth;
        if (read>=prior.end && read-prior.end<=adjacent)
            upper.add(std::chrono::duration_cast<Ns>(prior.cost).count());
    }
    void merge(const Contention& other) noexcept {
        upper.merge(other.upper);
        bytes.merge(other.bytes);
        depth.merge(other.depth);
        quotes+=other.quotes;
        after_depth+=other.after_depth;
    }
    void print(std::ostream& out,std::string_view symbol) const {
        out<<"BLOCK "<<symbol<<" quotes="<<quotes<<" after_depth="<<after_depth
           <<" possible="<<upper.count()<<" pct="<<(quotes ? 100.*upper.count()/quotes : 0)
           <<" threshold_us="<<adjacent.count()<<'\n';
        upper.print(out,symbol,"block-bound");
        depth.print(out,symbol,"depth-handler");
        bytes.print(out,symbol,"depth-bytes");
    }
};
} // namespace dt::profile
