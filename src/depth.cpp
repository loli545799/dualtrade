#include "dualtrade/depth.hpp"
#include "dualtrade/builtin.hpp"
#include "wire.hpp"
#include "book_scan.hpp"

#include <algorithm>
#include <array>
#include <numeric>
#include <memory>

namespace dt {
namespace {
// Neither decoder invokes user callbacks while JSON is live. Only typed
// levels and trades escape. Workers share this storage across instruments,
// never across threads, and never reserve a half-megabyte call frame.
struct FrameScratch {
    alignas(64) unsigned char values[512*1024];
    alignas(64) unsigned char parser[96*1024];
};

FrameScratch& scratch() {
    thread_local auto buffer = std::make_unique_for_overwrite<FrameScratch>();
    return *buffer;
}

WireStatus parse_feed(std::string_view frame,json::monotonic_resource& arena,FrameScratch& memory,
                      json::value& root,const Market& m,std::string_view channel) {
    json::parser parser({}, {}, memory.parser);
    parser.reset(&arena);
    boost::system::error_code ec;
    parser.write(frame,ec);
    if (ec || !okx(m)) return WireStatus::malformed;
    root=parser.release();
    auto event=wire::field(root,"event");
    if (wire::text(event)=="notice") return WireStatus::control;
    if (!wire::matches(root,m,channel)) return WireStatus::malformed;
    if (!event) return WireStatus::ok;
    return wire::text(event)=="subscribe" ? WireStatus::control : WireStatus::malformed;
}

auto locate(auto& levels, Side side, Fixed price) {
    return std::lower_bound(levels.begin(), levels.end(), price, [side](const Level& l, Fixed p) {
        return side == Side::buy ? l.price > p : l.price < p;
    });
}

bool better(Side side, Fixed a, Fixed b) {
    return side==Side::buy ? a>b : a<b;
}

bool apply_one(std::vector<Level>& levels, Level level, Side side, bool snapshot) {
    if (levels.empty() || better(side,levels.back().price,level.price)) {
        if (level.size) levels.push_back(level);
        return true;
    }
    auto it=levels.front().price==level.price ? levels.begin() : locate(levels,side,level.price);
    if (it!=levels.end() && it->price==level.price) {
        if (snapshot) return false;
        if (!level.size) levels.erase(it);
        else *it=level;
    } else if (level.size) {
        levels.insert(it,level);
    }
    return true;
}

// Preserve the last write at each price without applying hundreds of
// individual insert/erase shifts. Sort indices to keep the tie-breaker exact.
std::size_t normalize(std::span<Level> changes, Side side) {
    std::array<std::uint16_t,DepthBook::capacity*2> positions;
    std::iota(positions.begin(), positions.begin()+changes.size(), 0);
    std::sort(positions.begin(),positions.begin()+changes.size(),[&](auto a,auto b){
        auto x=changes[a].price, y=changes[b].price;
        return x==y ? a>b : better(side,x,y);
    });
    std::array<Level,DepthBook::capacity*2> ordered;
    std::size_t count=0;
    for (std::size_t i=0; i<changes.size(); ++i) {
        auto& level=changes[positions[i]];
        if (!count || ordered[count-1].price!=level.price) ordered[count++]=level;
    }
    std::copy_n(ordered.begin(),count,changes.begin());
    return count;
}

template<bool Track=false>
void patch_many(std::vector<Level>& levels,const auto& rows,Side side,
                std::vector<LevelChange>* changes_out=nullptr) {
    std::array<Level,DepthBook::capacity*2> changes;
    bool sorted=true;
    // Even a row below our depth cap can invalidate the entire frame.
    for (std::size_t i=0; i<rows.size(); ++i) {
        changes[i]=rows[i];
        if (i && !better(side,changes[i-1].price,changes[i].price)) sorted=false;
    }
    if (!Track && !sorted && rows.size()<64) {
        // Small unsorted frames still benefit from direct updates.
        for (std::size_t i=0; i<rows.size(); ++i) apply_one(levels,changes[i],side,false);
        return;
    }
    const auto count=sorted ? rows.size() : normalize({changes.data(),rows.size()},side);
    std::array<Level,DepthBook::capacity> result;
    std::size_t old=0, delta=0, out=0;
    while (out<result.size() && (old<levels.size() || delta<count)) {
        if (delta==count ||
            (old<levels.size() && better(side,levels[old].price,changes[delta].price))) {
            result[out++]=levels[old++];
        } else {
            const auto& update=changes[delta++];
            Fixed previous=0;
            if (old<levels.size() && levels[old].price==update.price) previous=levels[old++].size;
            if constexpr (Track) if (previous!=update.size)
                changes_out->push_back({side,update.price,previous,update.size});
            if (update.size) result[out++]=update;
        }
    }
    if constexpr (Track) for (;old<levels.size();++old)
        changes_out->push_back({side,levels[old].price,levels[old].size,0});
    levels.assign(result.begin(),result.begin()+out);
}

bool patch(std::vector<Level>& levels,std::span<const Level> rows,Side side,bool snapshot) {
    if (rows.size()>DepthBook::capacity*2) return false;
    for (const auto& v:rows)
        if (v.price<=0 || v.size<0 || (snapshot && !v.size)) return false;
    if (!snapshot && rows.size()>=32) patch_many(levels,rows,side);
    else for (const auto& v:rows) if (!apply_one(levels,v,side,snapshot)) return false;
    // Trim only after processing all deletions in this frame.
    if (levels.size() > DepthBook::capacity) levels.resize(DepthBook::capacity);
    return true;
}
// Common full-view case. On sorted, distinct edits record old sizes at
// the same lower_bound used to update the book. Fold final truncations
// into the change at that price, so a transient insertion is invisible.
bool tracked_patch(std::vector<Level>& levels,std::span<const Level> rows,Side side,
                   bool snapshot,unsigned n,std::vector<LevelChange>& delta) {
    if (rows.size()>DepthBook::capacity*2) return false;
    bool direct=n==DepthBook::capacity && !snapshot && rows.size()<32;
    for (std::size_t i=1;direct && i<rows.size();++i)
        direct=better(side,rows[i-1].price,rows[i].price);
    auto record=[&](Fixed px,Fixed from,Fixed to) {
        if (from!=to) delta.push_back({side,px,from,to});
    };
    if (direct) {
        for (auto l:rows) {
            if (l.price<=0 || l.size<0) return false;
            auto it=locate(levels,side,l.price);
            if (it!=levels.end() && it->price==l.price) {
                record(l.price,it->size,l.size);
                if (!l.size) levels.erase(it);
                else *it=l;
            } else if (l.size) {
                record(l.price,0,l.size);
                levels.insert(it,l);
            }
        }
        while (levels.size()>n) {
            auto tail=levels.back();
            levels.pop_back();
            auto it=std::find_if(delta.begin(),delta.end(),[&](auto& d){return d.price==tail.price;});
            if (it==delta.end()) record(tail.price,tail.size,0);
            else if (it->old_size) it->new_size=0;
            else delta.erase(it);
        }
        return true;
    }
    // Large edits already merge two ordered sequences. Emit changes while
    // both cursors are hot instead of copying and diffing the whole book.
    if (n==DepthBook::capacity && !snapshot) {
        for (const auto& l:rows) if (l.price<=0 || l.size<0) return false;
        patch_many<true>(levels,rows,side,&delta);
        return true;
    }
    std::array<Level,DepthBook::capacity> before;
    auto old=std::min<std::size_t>(n,levels.size());
    std::copy_n(levels.begin(),old,before.begin());
    if (snapshot) levels.clear();
    if (!patch(levels,rows,side,snapshot)) return false;
    auto count=std::min<std::size_t>(n,levels.size());
    // The union of two N-level prefixes has at most 2N distinct prices.
    for (std::size_t i=0,j=0;i<old || j<count;) {
        if (i==old || (j<count && better(side,levels[j].price,before[i].price))) {
            record(levels[j].price,0,levels[j].size);
            ++j;
        } else if (j==count || better(side,before[i].price,levels[j].price)) {
            record(before[i].price,before[i].size,0);
            ++i;
        } else {
            record(before[i].price,before[i].size,levels[j].size);
            ++i;
            ++j;
        }
    }
    return true;
}
} // namespace

DepthBook::DepthBook(Market m) : market_(std::move(m)) {
    bids_.reserve(capacity * 3);
    asks_.reserve(capacity * 3);
}

void DepthBook::track_changes(unsigned levels) {
    if (!levels || levels>capacity) throw std::invalid_argument("invalid depth prefix");
    for (auto& list:changes_) list.reserve(capacity*2);
    tracked_=levels;
}
void DepthBook::reset() {
    for (auto& list:changes_) list.clear();
    bids_.clear();
    asks_.clear();
    seq_ = -1;
    timestamp_ = 0;
    received_ = {};
    last_ = BookEvent::control;
}

WireStatus decode_book(const Market& m,std::string_view frame,BookPacket& result,Clock::time_point start) {
#ifndef DT_DOM_ONLY
    if (!okx(m)) return WireStatus::malformed;
    if (frame=="pong") return WireStatus::control;
    if (scan::book(m,frame,result,start)) return WireStatus::ok;
    ++scan::book_fallbacks;
#endif
    return scan::dom_book(m,frame,result,start);
}

WireStatus scan::dom_book(const Market& m,std::string_view frame,BookPacket& result,Clock::time_point start) {
    if (!okx(m)) return WireStatus::malformed;
    if (frame=="pong") return WireStatus::control;
    auto& memory=scratch();
    json::monotonic_resource arena(memory.values);
    json::value root(&arena);
    auto code=parse_feed(frame,arena,memory,root,m,"books");
    if (code!=WireStatus::ok) return code;
    auto row=wire::single(root);
    auto action=wire::text(root,"action");
    result.received=start;
    result.snapshot=action=="snapshot";
    if (!row || (!result.snapshot && action!="update") ||
        !wire::integer(wire::field(*row,"prevSeqId"),result.prev) ||
        !wire::integer(wire::field(*row,"seqId"),result.next) || result.next<0 ||
        !wire::integer(wire::field(*row,"ts"),result.ts) || result.ts<=0 ||
        (result.snapshot ? result.prev!=-1 : result.prev<0)) return WireStatus::malformed;
    std::int32_t checksum{};
    result.checksum.reset();
    if (wire::integer(wire::field(*row,"checksum"),checksum)) result.checksum=checksum;
    auto levels=[&](auto& dest,std::size_t& size,std::string_view key) {
        auto rows=wire::array(*row,key);
        if (!rows || rows->size()>dest.size()) return false;
        size=0;
        for (const auto& value:*rows) {
            auto r=value.if_array();
            auto& level=dest[size++];
            if (!r || r->size()<4 || !wire::amount(wire::text(&(*r)[0]),level.price) || !level.price ||
                !wire::amount(wire::text(&(*r)[1]),level.size) || (result.snapshot && !level.size) ||
                !wire::integer(&(*r)[3],level.orders)) return false;
        }
        return true;
    };
    if (!levels(result.bids,result.nb,"bids") || !levels(result.asks,result.na,"asks") ||
        (result.prev==result.next && (result.nb || result.na))) return WireStatus::malformed;
    return WireStatus::ok;
}

static BookEvent checked(BookEvent result) {
    if (result==BookEvent::gap) throw SequenceGap("books sequence gap, new snapshot required");
    require(result!=BookEvent::malformed,"invalid book data");
    return result;
}
BookEvent DepthBook::apply(std::string_view frame) { return checked(try_apply(frame)); }

BookEvent DepthBook::try_apply(std::string_view frame) {
    BookPacket packet;
    auto status=decode_book(market_,frame,packet,Clock::now());
    if (status==WireStatus::control) return BookEvent::control;
    if (status!=WireStatus::ok) {reset(); return BookEvent::malformed;}
    return try_levels(packet.view(market_));
}

BookEvent DepthBook::apply_levels(const BookUpdate& u) {return checked(try_levels(u));}

BookEvent DepthBook::try_levels(const BookUpdate& u) {
    return try_levels_at(u,Clock::now());
}
BookEvent DepthBook::try_levels_at(const BookUpdate& u,Clock::time_point now) {
    auto bad=[&] {reset(); return BookEvent::malformed;};
    if (!market_.same_instrument(u.market) || u.received==Clock::time_point{} || u.received>now ||
        u.next<0 || u.timestamp<=0) return bad();
    if (tracked_) for (auto& list:changes_) list.clear();
    if (u.snapshot) {
        if (u.previous!=-1) return bad();
        if (!tracked_) reset();
    } else {
        if (!ready() || u.previous!=seq_) { reset(); return BookEvent::gap; }
        if (u.next==u.previous) {
            if (!u.bids.empty() || !u.asks.empty()) return bad();
            received_=std::max(received_,u.received);
            return BookEvent::heartbeat;
        }
    }
    auto update=[&](auto& levels,auto rows,Side side){
        if (tracked_) return tracked_patch(levels,rows,side,u.snapshot,tracked_,changes_[unsigned(side)]);
        return patch(levels,rows,side,u.snapshot);
    };
    if (!update(bids_,u.bids,Side::buy) || !update(asks_,u.asks,Side::sell) ||
        bids_.empty() || asks_.empty() || bids_.front().price>=asks_.front().price) return bad();
    seq_=u.next;
    timestamp_=u.timestamp;
    received_=u.received;
    ++revision_;
    last_=u.snapshot ? BookEvent::snapshot : BookEvent::change;
    return last_;
}

Quote DepthBook::top() const {
    require(ready(), "book not synchronized");
    return {bids_.front().price, asks_.front().price, bids_.front().size, asks_.front().size,
        static_cast<std::uint64_t>(seq_), received_, timestamp_, market_.key()};
}

Fixed DepthBook::size_at(Side side, Fixed price) const {
    auto range = levels(side);
    if (!range.empty() && range.front().price==price) return range.front().size;
    auto it = locate(range, side, price);
    return it != range.end() && it->price == price ? it->size : 0;
}

TradeTape::TradeTape(Market m) : market_(std::move(m)) {
    require(okx(market_), "trades-all requires an OKX market");
    batch_.reserve(16);
}
std::span<const Trade> TradeTape::apply(std::string_view frame) {
    std::span<const Trade> result;
    require(try_apply(frame,result)!=WireStatus::malformed,"invalid trades");
    return result;
}

WireStatus TradeTape::try_apply(std::string_view frame,std::span<const Trade>& out) {
    out={};
    batch_.clear();
    if (frame=="pong") return WireStatus::control;
    auto& memory=scratch();
    json::monotonic_resource arena(memory.values);
    json::value root(&arena);
    auto code=parse_feed(frame,arena,memory,root,market_,"trades-all");
    if (code!=WireStatus::ok) return code;
    auto rows=wire::array(root,"data");
    if (!rows) return WireStatus::malformed;
    for (const auto& row:*rows) {
        auto side=wire::text(row,"side");
        Trade t{};
        t.source=market_.key();
        t.taker=side=="buy" ? Side::buy : Side::sell;
        if (wire::text(row,"instId")!=market_.symbol || (side!="buy" && side!="sell") ||
            !wire::integer(wire::field(row,"tradeId"),t.id) || t.id<=0 ||
            !wire::integer(wire::field(row,"ts"),t.timestamp) || t.timestamp<=0 ||
            !wire::amount(wire::text(row,"px"),t.price) || !t.price ||
            !wire::amount(wire::text(row,"sz"),t.size) || !t.size) return WireStatus::malformed;
        if (t.id>last_) batch_.push_back(t);
    }
    bool conflict=false;
    if (batch_.size()>1) {
        std::sort(batch_.begin(),batch_.end(),[](auto& x,auto& y){return x.id<y.id;});
        auto end=std::unique(batch_.begin(),batch_.end(),[&](const auto& x,const auto& y){
            if (x.id!=y.id) return false;
            if (x.timestamp!=y.timestamp || x.taker!=y.taker || x.price!=y.price || x.size!=y.size)
                conflict=true;
            return true;
        });
        if (conflict) return WireStatus::malformed;
        batch_.erase(end,batch_.end());
    }
    if (!batch_.empty()) last_=batch_.back().id;
    out=batch_;
    return WireStatus::ok;
}
} // namespace dt
