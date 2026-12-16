#include "dualtrade/depth.hpp"
#include "dualtrade/builtin.hpp"
#include "json.hpp"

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

json::value parse_feed(std::string_view frame, json::static_resource& arena, FrameScratch& memory) {
    json::parser parser({}, {}, memory.parser);
    parser.reset(&arena);
    parser.write(frame);
    return parser.release();
}

bool control(const json::value& root, const Market& m, std::string_view channel) {
    if (auto* e = root.as_object().if_contains("event")) {
        if (e->as_string() == "notice") return true;
        require(e->as_string() == "subscribe", "OKX feed subscription rejected");
    }
    const auto& arg = root.at("arg");
    require(str(arg, "instId") == m.symbol && str(arg, "channel") == channel,
            "unexpected feed channel or instrument");
    return root.as_object().contains("event");
}

auto locate(auto& levels, Side side, Fixed price) {
    return std::lower_bound(levels.begin(), levels.end(), price, [side](const Level& l, Fixed p) {
        return side == Side::buy ? l.price > p : l.price < p;
    });
}

Level parse_level(Level level, bool snapshot) {
    require(level.price>0 && level.size>=0 && (!snapshot || level.size>0), "invalid depth level");
    return level;
}

Level parse_level(const json::value& value, bool snapshot) {
    const auto& row = value.as_array();
    const Fixed px = decimal(row.at(0).as_string());
    const Fixed qty = decimal(row.at(1).as_string());
    auto count = integer(row.at(3));
    require(px > 0 && count >= 0 && count <= UINT32_MAX && (!snapshot || qty > 0),
            "invalid depth level");
    return {px,qty,static_cast<std::uint32_t>(count)};
}

bool better(Side side, Fixed a, Fixed b) {
    return side==Side::buy ? a>b : a<b;
}

void apply_one(std::vector<Level>& levels, Level level, Side side, bool snapshot) {
    if (levels.empty() || better(side,levels.back().price,level.price)) {
        if (level.size) levels.push_back(level);
        return;
    }
    auto it=levels.front().price==level.price ? levels.begin() : locate(levels,side,level.price);
    if (it!=levels.end() && it->price==level.price) {
        require(!snapshot, "duplicate snapshot price");
        if (!level.size) levels.erase(it);
        else *it=level;
    } else if (level.size) {
        levels.insert(it,level);
    }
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

void patch_many(std::vector<Level>& levels, const auto& rows, Side side) {
    std::array<Level,DepthBook::capacity*2> changes;
    bool sorted=true;
    // Even a row below our depth cap can invalidate the entire frame.
    for (std::size_t i=0; i<rows.size(); ++i) {
        changes[i]=parse_level(rows[i],false);
        if (i && !better(side,changes[i-1].price,changes[i].price)) sorted=false;
    }
    if (!sorted && rows.size()<64) {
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
            if (old<levels.size() && levels[old].price==update.price) ++old;
            if (update.size) result[out++]=update;
        }
    }
    levels.assign(result.begin(),result.begin()+out);
}

void patch(std::vector<Level>& levels, const auto& rows, Side side, bool snapshot) {
    require(rows.size() <= DepthBook::capacity * 2, "oversized book change");
    if (!snapshot && rows.size()>=32) patch_many(levels,rows,side);
    else for (const auto& value:rows) apply_one(levels,parse_level(value,snapshot),side,snapshot);
    // Trim only after processing all deletions in this frame.
    if (levels.size() > DepthBook::capacity) levels.resize(DepthBook::capacity);
}
} // namespace

DepthBook::DepthBook(Market m) : market_(std::move(m)) {
    bids_.reserve(capacity * 3);
    asks_.reserve(capacity * 3);
}

void DepthBook::reset() {
    bids_.clear();
    asks_.clear();
    seq_ = -1;
    timestamp_ = 0;
    received_ = {};
    last_ = BookEvent::control;
}

BookEvent DepthBook::apply(std::string_view frame) try {
    require(okx(market_), "raw books frames require an OKX market");
    if (frame == "pong") return BookEvent::control;
    const auto received = Clock::now();
    auto& memory=scratch();
    json::static_resource arena(memory.values);
    auto root=parse_feed(frame,arena,memory);
    if (control(root, market_, "books")) return BookEvent::control;
    const auto& row = only_row(root);
    const bool snapshot = str(root,"action") == "snapshot";
    require(snapshot || str(root,"action") == "update", "unknown book action");
    const auto prev = integer(row.at("prevSeqId"));
    const auto next = integer(row.at("seqId"));
    const auto ts = integer(row.at("ts"));
    const auto& bids = row.at("bids").as_array();
    const auto& asks = row.at("asks").as_array();
    return commit(snapshot,prev,next,ts,bids,asks,received);
} catch (...) {
    reset();
    throw;
}

BookEvent DepthBook::apply_levels(const BookUpdate& update) try {
    require(market_.same_instrument(update.market), "depth instrument mismatch");
    require(update.received!=Clock::time_point{} && update.received<=Clock::now(), "invalid receive time");
    return commit(update.snapshot,update.previous,update.next,update.timestamp,
                  update.bids,update.asks,update.received);
} catch (...) {
    reset();
    throw;
}

template<class Rows>
BookEvent DepthBook::commit(bool snapshot, std::int64_t prev, std::int64_t next, std::int64_t ts,
                            const Rows& bids, const Rows& asks, Clock::time_point received) {
    require(next >= 0 && ts > 0, "invalid book timestamp or sequence");
    if (snapshot) {
        require(prev == -1, "invalid snapshot predecessor");
        reset();
    } else {
        // OKX may reset the sequence downward on maintenance. The link to the
        // previous frame is authoritative. The old checksum field is retired.
        if (!ready() || prev != seq_) throw SequenceGap("books sequence gap, new snapshot required");
        if (next == prev) {
            require(bids.empty() && asks.empty(), "unexpected duplicate depth change");
            return BookEvent::heartbeat;
        }
    }
    patch(bids_, bids, Side::buy, snapshot);
    patch(asks_, asks, Side::sell, snapshot);
    require(!bids_.empty() && !asks_.empty() && bids_.front().price < asks_.front().price,
            "invalid or crossed depth");
    seq_ = next;
    timestamp_ = ts;
    received_ = received;
    ++revision_;
    last_=snapshot ? BookEvent::snapshot : BookEvent::change;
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
    batch_.clear();
    if (frame == "pong") return {};
    auto& memory=scratch();
    json::static_resource arena(memory.values);
    auto root=parse_feed(frame,arena,memory);
    if (control(root, market_, "trades-all")) return {};
    for (const auto& row : root.at("data").as_array()) {
        require(str(row, "instId") == market_.symbol, "wrong trade instrument");
        auto side = str(row, "side");
        require(side == "buy" || side == "sell", "invalid taker side");
        Trade t{integer(row.at("tradeId")), integer(row.at("ts")), side=="buy" ? Side::buy : Side::sell,
                number(row,"px"), number(row,"sz"), market_.key()};
        require(t.id > 0 && t.timestamp > 0 && t.price > 0 && t.size > 0, "invalid trade");
        if (t.id > last_) batch_.push_back(t);
    }
    if (batch_.size()<=1) {
        if (!batch_.empty()) last_=batch_.front().id;
        return batch_;
    }
    std::sort(batch_.begin(), batch_.end(), [](auto& x, auto& y) { return x.id < y.id; });
    auto end = std::unique(batch_.begin(), batch_.end(), [](const auto& x, const auto& y) {
        if (x.id!=y.id) return false;
        require(x.timestamp==y.timestamp && x.taker==y.taker && x.price==y.price && x.size==y.size,
                "conflicting duplicate trade");
        return true;
    });
    batch_.erase(end, batch_.end());
    if (!batch_.empty()) last_ = batch_.back().id;
    return batch_;
}
} // namespace dt
