#pragma once
#include "dualtrade/depth.hpp"
#include <algorithm>
#include <ostream>
#include <memory>
#include <type_traits>

namespace dt {
class ArrivalStats {
    struct Seen { std::uint64_t seq{}; Clock::time_point time{}; unsigned mask{}; };
    std::array<Seen,2048> recent_{};
    std::array<std::int64_t,4096> lag_{};
public:
    std::size_t pairs{},wins[2]{};
    void record(unsigned source,std::uint64_t seq,Clock::time_point t) {
        auto& slot=recent_[seq%recent_.size()];
        unsigned bit=1u<<source;
        if (!slot.mask || seq!=slot.seq) {slot={seq,t,bit}; return;}
        if (slot.mask&bit) return;
        ++wins[1-source];
        slot.mask|=bit;
        lag_[pairs++%lag_.size()]=std::chrono::duration_cast<std::chrono::nanoseconds>(t-slot.time).count();
    }
    void print(std::ostream& out,std::string_view symbol,std::string_view channel) const {
        auto lags=lag_;
        auto n=std::min(pairs,lags.size());
        out<<"DUAL "<<symbol<<" channel="<<channel<<" paired="<<pairs;
        if (n) {
            std::sort(lags.begin(),lags.begin()+n);
            out<<" first0_pct="<<100.*wins[0]/pairs<<" first1_pct="<<100.*wins[1]/pairs
               <<" lag_n="<<n<<" p50_ns="<<lags[(n-1)/2]<<" p99_ns="<<lags[(99*n-1)/100];
        }
        out<<'\n';
    }
};

enum class Merge { more, stop, gap };
// Single executor, ordered streams. A quote sequence can legitimately skip
// numbers. Only books have an authoritative predecessor link.
template<class T,unsigned Window=64> class Twin {
    struct Item {
        std::uint64_t seq;
        std::optional<std::uint64_t> prev;
        Clock::time_point read;
        T value;
    };
    std::unique_ptr<Item[]> held_;
    std::size_t count_{};
    unsigned sources_;
    // BBO is a complete snapshot. Only event streams require gap buffering.
    static constexpr bool snapshot_feed=std::is_same_v<T,Quote>;
    std::uint64_t buffered_{};
    bool online_[2]{};
    std::uint64_t high_[2]{};
    std::optional<std::uint64_t> last_;
    std::int64_t exchange_ms_{},candidate_ms_{},epoch_ms_{};
    unsigned regressions_{},epochs_{};
    bool passed(std::uint64_t seq) const {
        for (unsigned i=0;i<sources_;++i) if (online_[i] && high_[i]<seq) return false;
        return true;
    }
    template<class Emit> Merge drain(Emit& emit) {
        while (count_) {
            auto first=std::min_element(held_.get(),held_.get()+count_,[](auto& a,auto& b){return a.seq<b.seq;});
            if (first->seq>*last_) {
                if (first->prev && first->prev!=last_)
                    return passed(*first->prev) ? Merge::gap : Merge::more;
                if (!first->prev && first->seq-*last_>1 && !passed(first->seq-1)) return Merge::more;
                last_=first->seq;
                if (!emit(first->value,first->read)) return Merge::stop;
            }
            --count_;
            if (first!=held_.get()+count_) *first=held_[count_];
        }
        return Merge::more;
    }
public:
    ArrivalStats stats;
    explicit Twin(unsigned sources):sources_(sources) {
        if (sources!=1 && sources!=2) throw std::invalid_argument("expected 1 or 2 sources");
        if (!snapshot_feed && sources==2) held_=std::make_unique_for_overwrite<Item[]>(Window);
        online_[0]=true;
        online_[1]=sources==2;
    }
    std::uint64_t buffered() const {return buffered_;}
    unsigned epochs() const noexcept {return epochs_;}
    unsigned sources() const {return sources_;}
    bool online(unsigned i) const {return i<sources_ && online_[i];}
    void reset() {
        last_.reset();
        exchange_ms_=candidate_ms_=epoch_ms_=regressions_=0;
        count_=0;
        high_[0]=high_[1]=0;
    }
    template<class Emit> Merge drop(unsigned i,Emit&& emit) {
        if (i>=sources_) return Merge::gap;
        online_[i]=false;
        high_[i]=0;
        if (!online_[0] && !online_[1]) {reset();return Merge::gap;}
        return drain(emit);
    }
    template<class Emit>
    Merge accept(unsigned i,std::uint64_t seq,std::optional<std::uint64_t> prev,bool snapshot,
                 Clock::time_point read,const T& value,Emit&& emit) {
        if (i>=sources_) return Merge::gap;
        online_[i]=true;
        if (sources_==2 && !snapshot && seq!=prev) stats.record(i,seq,read);
        if constexpr (snapshot_feed) {
            // Count distinct, advancing timestamps, not duplicate copies.
            // After a reset a late high sequence from the old epoch is stale.
            if (epoch_ms_ && value.exchange_ms<epoch_ms_) return Merge::more;
            if (last_ && seq<=*last_) {
                if (seq==*last_ || value.exchange_ms<=std::max(exchange_ms_,candidate_ms_)) return Merge::more;
                candidate_ms_=value.exchange_ms;
                if (++regressions_<3) return Merge::more;
                reset();
                epoch_ms_=value.exchange_ms;
                ++epochs_;
            }
            regressions_=0;
            candidate_ms_=0;
            exchange_ms_=std::max(exchange_ms_,value.exchange_ms);
            last_=seq;
            return emit(value,read) ? Merge::more : Merge::stop;
        }
        high_[i]=std::max(high_[i],seq);
        if (prev && seq<*prev && prev==last_) return Merge::gap; // new epoch
        if ((last_ && seq<=*last_) || (snapshot && last_)) return drain(emit);
        if (!last_ && prev) return Merge::gap;
        if (!last_ || (prev ? prev==last_ : (seq-*last_==1 || (!count_ && passed(seq-1))))) {
            last_=seq;
            if (!emit(value,read)) return Merge::stop;
        } else {
            if (sources_==1) return Merge::gap;
            for (std::size_t j=0;j<count_;++j)
                if (held_[j].seq==seq) return drain(emit);
            if (count_==Window) return Merge::gap;
            ++buffered_;
            held_[count_++]={seq,prev,read,value};
        }
        return drain(emit);
    }
};
} // namespace dt
