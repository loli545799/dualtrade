#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <ostream>

namespace dt::profile {
// Exact for magnitudes below 256. Each subsequent octave has 128 bins.
// Negative samples use a mirrored range, only needed for clock differences.
template<bool Signed=false>
class Histogram {
    using I=std::int64_t;
    using U=std::uint64_t;
    static constexpr unsigned stride=128, span=57*stride+1;
    static constexpr unsigned origin=Signed ? span : 0;
    std::array<U,origin+span> bins_{};
    U count_{};
    I maximum_=std::numeric_limits<I>::min();

    static unsigned index(U n) noexcept {
        unsigned shift=std::max<unsigned>(8,std::bit_width(n))-8;
        return shift*stride+unsigned(n>>shift);
    }
    static U lower(unsigned i) noexcept {
        if (i<stride) return i;
        return U(stride+i%stride)<<(i/stride-1);
    }
    static U magnitude(I n) noexcept { return n<0 ? U(0)-U(n) : U(n); }
public:
    static U width(I n) noexcept {
        auto b=index(magnitude(n));
        return lower(b+1)-lower(b);
    }
    void add(I n) noexcept {
        if constexpr (!Signed) n=std::max<I>(0,n);
        const unsigned i=index(magnitude(n));
        ++bins_[Signed && n<0 ? origin-i : origin+i];
        ++count_;
        maximum_=std::max(maximum_,n);
    }
    void merge(const Histogram& other) noexcept {
        for (unsigned i=0;i<bins_.size();++i) bins_[i]+=other.bins_[i];
        count_+=other.count_;
        maximum_=std::max(maximum_,other.maximum_);
    }
    U count() const noexcept {return count_;}
    I maximum() const noexcept {return count_ ? maximum_ : 0;}
    I quantile(unsigned permille) const noexcept {
        if (!count_) return 0;
        auto rank=(std::clamp(permille,1u,1000u)*count_+999)/1000;
        for (unsigned i=0;i<bins_.size();++i) {
            if (rank<=bins_[i]) {
                if (i<origin) return I(U(0)-lower(origin-i));
                return I(lower(i-origin));
            }
            rank-=bins_[i];
        }
        return maximum();
    }
    void print(std::ostream& out,std::string_view symbol,std::string_view name) const {
        out<<"DIST "<<symbol<<" segment="<<name<<" n="<<count()
           <<" p50="<<quantile(500)<<" p90="<<quantile(900)
           <<" p99="<<quantile(990)<<" p999="<<quantile(999)<<" max="<<maximum()<<'\n';
    }
};
} // namespace dt::profile
