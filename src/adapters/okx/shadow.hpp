#pragma once
#include "dualtrade/runner.hpp"
#include "infra/metrics/histogram.hpp"
#include "book_scan.hpp"
#include "market/twin.hpp"

namespace dt::profile {
using namespace std::chrono;
inline std::int64_t ns(Clock::duration d) {return duration_cast<nanoseconds>(d).count();}

struct ShadowStats {
    enum Stage {parse, decide, total, encode, encoded, depth_parse, depth_apply, depth_total, rows,
                idle0, idle1, idle2, idle3, idle4, stages};
    static constexpr std::array<std::string_view,stages> names{
        "t0-t1","t1-t2","t0-t2","t2-t2e","t0-t2e","depth-decode","depth-apply",
        "depth-total","rows","idle-lt100us","idle-100us-1ms","idle-1-10ms","idle-10-100ms","idle-ge100ms"};
    std::array<Histogram<>,stages> dist;
    Histogram<true> bbo_wall,book_wall;
    std::uint64_t zero{},present{},gaps{},bbo_rx{},book_rx{},bbo_fallbacks{},book_fallbacks{};
    void merge(const ShadowStats& other) {
        for (unsigned i=0;i<stages;++i) dist[i].merge(other.dist[i]);
        bbo_wall.merge(other.bbo_wall);
        book_wall.merge(other.book_wall);
        zero+=other.zero;
        present+=other.present;
        gaps+=other.gaps;
        bbo_rx+=other.bbo_rx;
        book_rx+=other.book_rx;
        bbo_fallbacks+=other.bbo_fallbacks;
        book_fallbacks+=other.book_fallbacks;
    }
    void print(std::ostream& out,std::string_view symbol) const {
        for (unsigned i=0;i<stages;++i) dist[i].print(out,symbol,names[i]);
        bbo_wall.print(out,symbol,"bbo-wall");
        book_wall.print(out,symbol,"book-wall");
        out<<"INPUT "<<symbol<<" bbo_rx="<<bbo_rx<<" book_rx="<<book_rx<<" checksum_present="<<present
           <<" checksum_zero="<<zero<<" bbo_fallbacks="<<bbo_fallbacks
           <<" book_fallbacks="<<book_fallbacks<<" gaps="<<gaps<<'\n';
    }
    static unsigned bucket(Clock::duration idle) {
        return idle0+(idle>=100us)+(idle>=1ms)+(idle>=10ms)+(idle>=100ms);
    }
    // Read the wall clock after the timed segments and project it back to
    // frame completion. Exchange timestamps are in ms.
    static std::int64_t delta(Clock::time_point read,std::int64_t ms) {
        auto wall=duration_cast<nanoseconds>(system_clock::now().time_since_epoch()).count();
        auto local=wall-ns(Clock::now()-read);
        if (ms>INT64_MAX/1000000) return INT64_MIN;
        return local-ms*1000000;
    }
};

struct TimedBook : BookPacket {
    Clock::time_point decoded;
};

// One instance per symbol. Encoded bytes never leave this object.
class ShadowPath {
    const Market& market_;
    const Rules rules_;
    WsOrderCodec codec_;
    WsFrame scratch_;
    DepthBook book_;
    TimedBook packet_{};
    ShadowStats& stats_;
    using S=ShadowStats;
public:
    Twin<Quote> bbo;
    Twin<TimedBook,16> books;

    ShadowPath(const Market& market,const Rules& rules,unsigned sources,S& stats)
        :market_(market),rules_(rules),codec_(market,rules),book_(market),stats_(stats),
         bbo(sources),books(sources) {}

    // 'observing' gates statistics only. Consume both streams during startup
    // so the book is usable at the common start time.
    WireStatus quote(unsigned source,std::string_view frame,Clock::time_point t0,
                     Clock::time_point prior,bool observing) {
        Quote q;
        const auto before=scan::quote_fallbacks;
        auto result=try_quote(market_,frame,q);
        if (result!=WireStatus::ok) return result;
        bbo.accept(source,q.sequence,{},false,t0,q,[&](const Quote& value,auto read){
            auto order=sample_order(market_,rules_,value,ClientId("dt000000000000000000000000"));
            auto decision=Clock::now();
            codec_.encode(scratch_,Action::place,order,now_ms());
            auto end=Clock::now();
            if (observing) {
                auto& d=stats_.dist;
                d[S::parse].add(ns(value.received-read));
                d[S::decide].add(ns(decision-value.received));
                d[S::total].add(ns(decision-read));
                d[S::encode].add(ns(end-decision));
                d[S::encoded].add(ns(end-read));
                d[S::bucket(read-prior)].add(ns(decision-read));
                stats_.bbo_wall.add(S::delta(read,value.exchange_ms));
            }
            return true;
        });
        if (observing) {
            ++stats_.bbo_rx;
            stats_.bbo_fallbacks+=scan::quote_fallbacks-before;
        }
        return result;
    }

    WireStatus depth(unsigned source,std::string_view frame,Clock::time_point t0,
                     Clock::time_point start,Clock::time_point stop) {
        const auto before=scan::book_fallbacks;
        auto result=decode_book(market_,frame,packet_,t0);
        packet_.decoded=Clock::now();
        if (result!=WireStatus::ok) return result;
        if (t0>=start && t0<stop) {
            ++stats_.book_rx;
            stats_.book_fallbacks+=scan::book_fallbacks-before;
            stats_.present+=packet_.checksum.has_value();
            stats_.zero+=packet_.checksum==0;
        }
        std::optional<std::uint64_t> prev;
        if (!packet_.snapshot) prev=packet_.prev;
        auto merge=books.accept(source,packet_.next,prev,packet_.snapshot,t0,packet_,
            [&](const TimedBook& data,auto read){
                auto event=book_.try_levels(data.view(market_));
                auto end=Clock::now();
                if (event==BookEvent::gap || event==BookEvent::malformed) return false;
                if (read>=start && read<stop) {
                    auto& d=stats_.dist;
                    d[S::depth_parse].add(ns(data.decoded-read));
                    d[S::depth_apply].add(ns(end-data.decoded));
                    d[S::depth_total].add(ns(end-read));
                    d[S::rows].add(data.na+data.nb);
                    stats_.book_wall.add(S::delta(read,data.ts));
                }
                return true;
            });
        if (merge!=Merge::more) {
            ++stats_.gaps;
            throw SequenceGap("shadow depth link or book invalid");
        }
        return result;
    }
};

void run_shadow(std::span<const Symbol>,const MultiOptions&);
} // namespace dt::profile
