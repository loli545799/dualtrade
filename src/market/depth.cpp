#include "dualtrade/market/book.hpp"

#include <algorithm>
#include <array>
#include <numeric>

namespace dt {
namespace {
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

BookEvent DepthBook::checked(BookEvent result) {
    if (result==BookEvent::gap) throw SequenceGap("books sequence gap, new snapshot required");
    if (result==BookEvent::malformed) throw std::runtime_error("invalid book data");
    return result;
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
    if (!ready()) throw std::runtime_error("book not synchronized");
    return {bids_.front().price, asks_.front().price, bids_.front().size, asks_.front().size,
        static_cast<std::uint64_t>(seq_), received_, timestamp_, market_.key()};
}

Fixed DepthBook::size_at(Side side, Fixed price) const {
    auto range = levels(side);
    if (!range.empty() && range.front().price==price) return range.front().size;
    auto it = locate(range, side, price);
    return it != range.end() && it->price == price ? it->size : 0;
}
} // namespace dt
