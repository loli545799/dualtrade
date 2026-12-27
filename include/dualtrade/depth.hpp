#pragma once

#include "orders.hpp"
#include <span>

namespace dt {
struct Level {
    Fixed price, size;
    std::uint32_t orders;
};
struct LevelChange {
    Side side;
    Fixed price,old_size,new_size;
};
struct Trade {
    std::int64_t id, timestamp;
    Side taker;
    Fixed price, size;
    InstrumentKey source{};
};
struct SequenceGap : std::runtime_error { using std::runtime_error::runtime_error; };
enum class BookEvent { control, snapshot, change, heartbeat, gap, malformed };

// An adapter validates the instrument and maps its sequence scheme to
// opaque, nonnegative links. A snapshot starts a chain with previous=-1.
// A delta must link to the last accepted sequence, even across a counter
// reset. Equal links with no rows are a heartbeat. Views are borrowed for
// this call only and must not alias this book.
struct BookUpdate {
    const Market& market;
    bool snapshot;
    std::int64_t previous, next, timestamp;
    std::span<const Level> bids, asks;
    Clock::time_point received;
};

// One writer per instrument. Spans are valid until the next message or reset.
class DepthBook {
    Market market_;
    std::vector<Level> bids_, asks_;
    // Opt in once at startup. Changes describe membership of the requested
    // prefix, including price levels shifted across its boundary.
    std::array<std::vector<LevelChange>,2> changes_;
    unsigned tracked_{};
    std::int64_t seq_ = -1, timestamp_ = 0;
    Clock::time_point received_{};
    std::uint64_t revision_{};
    BookEvent last_{BookEvent::control};
    static BookEvent checked(BookEvent);

public:
    static constexpr size_t capacity = 400;
    explicit DepthBook(Market);
    void track_changes(unsigned levels=capacity);
    unsigned tracked() const noexcept {return tracked_;}
    std::span<const LevelChange> changes(Side side) const noexcept {return changes_[unsigned(side)];}
    void reset();
    BookEvent try_levels(const BookUpdate&);
    // Replaying on a different boot must use the recording's monotonic epoch.
    BookEvent try_levels_at(const BookUpdate&, Clock::time_point now);
    BookEvent apply_levels(const BookUpdate&);
    // OKX compatibility entry points. Other adapters supply BookUpdate.
    BookEvent try_apply(std::string_view frame);
    BookEvent apply(std::string_view frame);
    std::uint64_t revision() const noexcept { return revision_; }
    BookEvent last_update() const noexcept { return last_; }
    bool ready() const { return seq_ >= 0; }
    std::int64_t sequence() const { return seq_; }
    std::int64_t timestamp() const { return timestamp_; }
    const Market& market() const { return market_; }
    std::span<const Level> levels(Side resting) const {
        return resting == Side::buy ? bids_ : asks_;
    }
    Quote top() const;
    Fixed size_at(Side resting, Fixed price) const;
};

// OKX books adapter. Owning storage is only copied when a preceding
// link is still missing.
struct BookPacket {
    bool snapshot;
    std::int64_t prev,next,ts;
    Clock::time_point received;
    std::array<Level,DepthBook::capacity*2> bids,asks;
    std::size_t nb,na;
    std::optional<std::int32_t> checksum;
    BookUpdate view(const Market& m) const {
        return {m,snapshot,prev,next,ts,{bids.data(),nb},{asks.data(),na},received};
    }
};
WireStatus decode_book(const Market&,std::string_view,BookPacket&,Clock::time_point);

// The business WebSocket supplies individual executions, including those
// with the same timestamp. Keep a trade watermark across WS reconnects.
class TradeTape {
    Market market_;
    std::int64_t last_ = 0;
    std::vector<Trade> batch_;
public:
    explicit TradeTape(Market);
    WireStatus try_apply(std::string_view,std::span<const Trade>&);
    std::span<const Trade> apply(std::string_view frame);
};

struct FeedHandler {
    std::function<bool(const DepthBook&, BookEvent)> book;
    std::function<void(const Trade&)> trade;
    std::function<void()> disconnected;
    unsigned sources=1;
};
void okx_feed(const Market&, const FeedHandler&, unsigned retries = 3);
} // namespace dt
