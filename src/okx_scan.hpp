#pragma once
#include "dualtrade/market.hpp"
#include <charconv>
#include <limits>

namespace dt::scan {
// This decoder recognizes a closed subset of the wire grammar. A false
// result always sends the original, unmodified frame to the DOM decoder.
inline thread_local std::uint64_t quote_fallbacks{};
WireStatus dom_quote(const Market&,std::string_view,Quote&);

class Cursor {
    const char* p_;
    const char* end_;
    static bool space(char ch) {
        return ch==' ' || ch=='\t' || ch=='\n' || ch=='\r';
    }
    void ws() {
        while (p_!=end_ && space(*p_)) ++p_;
    }
    bool raw(char ch) {
        if (p_==end_ || *p_!=ch) return false;
        ++p_;
        return true;
    }
    bool digit() const {return p_!=end_ && unsigned(*p_-'0')<10;}
public:
    explicit Cursor(std::string_view s):p_(s.data()),end_(s.data()+s.size()){}
    bool take(char ch) {
        ws();
        return raw(ch);
    }
    bool done() {
        ws();
        return p_==end_;
    }
    bool text(std::string_view& out) {
        if (!take('"')) return false;
        const auto begin=p_;
        while (p_!=end_) {
            unsigned char c=*p_++;
            if (c=='"') {
                out={begin,std::size_t(p_-begin-1)};
                return true;
            }
            if (c=='\\' || c<32 || c>=127) return false;
        }
        return false;
    }
    bool literal(std::string_view s) {
        if (!take('"') || std::size_t(end_-p_)<=s.size() ||
            std::string_view(p_,s.size())!=s) return false;
        p_+=s.size();
        return raw('"');
    }
    // Each field owns one bit. Unknown, missing and duplicate fields
    // cannot take the fast path, even with a different member order.
    template<class Member>
    unsigned object(Member member) {
        if (!take('{')) return 0;
        unsigned seen=0;
        do {
            std::string_view key;
            if (!text(key) || !take(':')) return 0;
            unsigned bit=member(key);
            if (!bit || (seen&bit)) return 0;
            seen|=bit;
        } while (take(','));
        return take('}') ? seen : 0;
    }
    bool argument(const Market& m,std::string_view channel) {
        return object([&](std::string_view key){
            if (key=="channel") return literal(channel) ? 1 : 0;
            if (key=="instId") return literal(m.symbol) ? 2 : 0;
            return 0;
        })==3;
    }
    template<class Integer>
    bool integer(Integer& out,bool quoted_only=false) {
        ws();
        bool quoted=raw('"');
        if ((!quoted && quoted_only) || p_==end_) return false;
        auto first=p_;
        if (!quoted && *first=='-') ++first;
        auto [ptr,err]=std::from_chars(p_,end_,out);
        if (err!=std::errc{}) return false;
        // Strings may contain leading zeroes, JSON integers may not.
        if (!quoted && ptr-first>1 && *first=='0') return false;
        p_=ptr;
        return !quoted || raw('"');
    }
    bool amount(Fixed& value) {
        if (!take('"') || !digit()) return false;
        // Up to ten integer digits plus eight fractional digits always
        // fit the signed 64-bit fixed point representation.
        const auto begin=p_;
        Fixed v=0;
        do {
            if (p_-begin==10) return false;
            v=v*10+(*p_++-'0');
        } while (digit());
        unsigned decimals=0;
        if (raw('.')) {
            if (!digit()) return false;
            do {
                if (++decimals>8) return false;
                v=v*10+(*p_++-'0');
            } while (digit());
        }
        if (!raw('"')) return false;
        constexpr Fixed scale[]{unit,10000000,1000000,100000,10000,1000,100,10,1};
        value=v*scale[decimals];
        return true;
    }
    bool level(Fixed& price,Fixed& size,std::uint32_t& orders) {
        return take('[') && amount(price) && price>0 && take(',') && amount(size)
            && take(',') && literal("0") && take(',') && integer(orders,true) && take(']');
    }
};

inline bool quote(const Market& m,std::string_view frame,Quote& q) {
    Cursor c(frame);
    auto side=[&](Fixed& price,Fixed& size){
        std::uint32_t orders;
        return c.take('[') && c.level(price,size,orders) && size>0 && c.take(']');
    };
    auto row=[&](std::string_view key){
        if (key=="asks") return side(q.ask,q.ask_size) ? 1 : 0;
        if (key=="bids") return side(q.bid,q.bid_size) ? 2 : 0;
        if (key=="ts") return c.integer(q.exchange_ms) && q.exchange_ms>0 ? 4 : 0;
        if (key=="seqId") return c.integer(q.sequence) ? 8 : 0;
        return 0;
    };
    auto root=c.object([&](std::string_view key){
        if (key=="arg") return c.argument(m,"bbo-tbt") ? 1 : 0;
        if (key=="data") return c.take('[') && c.object(row)==15 && c.take(']') ? 2 : 0;
        return 0;
    });
    return root==3 && q.ask>q.bid && c.done();
}
} // namespace dt::scan
