#pragma once
#include "market.hpp"
#include <vector>
#include <iosfwd>
namespace dt {
struct Tick {
    Clock::time_point read{},parsed{},decision{},queued{},initiated{},written{};
};
class LatencyLog {
    std::vector<Tick> ring_;
    std::size_t count_{};
public:
    explicit LatencyLog(std::size_t capacity=256):ring_(capacity ? capacity : 1){}
    void add(Tick t) noexcept { ring_[count_++%ring_.size()]=t; }
    std::size_t count() const {return count_;}
    void print(std::ostream&,std::string_view symbol) const;
};
struct WriteStamp {
    LatencyLog* log{};
    Tick tick{};
    void complete(Clock::time_point time) noexcept {
        if (!log) return;
        tick.written=time;
        log->add(tick);
    }
};
} // namespace dt
