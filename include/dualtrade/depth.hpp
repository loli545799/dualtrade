#pragma once

#include "orders.hpp"
#include <span>

namespace dt {
struct Level {
    Fixed price, size;
    std::uint32_t orders;
};
struct Trade {
    std::int64_t id, timestamp;
    Side taker;
    Fixed price, size;
    InstrumentKey source{};
};
struct SequenceGap : std::runtime_error { using std::runtime_error::runtime_error; };
enum class BookEvent { control, snapshot, change, heartbeat };

// Views are borrowed only for this call and must not alias this book.
// An adapter must validate the wire
// instrument and map its sequence scheme to the previous/next link.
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
    std::int64_t seq_ = -1, timestamp_ = 0;
    Clock::time_point received_{};
    std::uint64_t revision_{};
    BookEvent last_{BookEvent::control};
    template<class Rows>
    BookEvent commit(bool, std::int64_t, std::int64_t, std::int64_t, const Rows&, const Rows&,
                     Clock::time_point);
public:
    static constexpr size_t capacity = 400;
    explicit DepthBook(Market);
    void reset();
    BookEvent apply(std::string_view frame);
    BookEvent apply_levels(const BookUpdate&);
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

// The business WebSocket supplies individual executions, including those
// with the same timestamp. Keep a trade watermark across WS reconnects.
class TradeTape {
    Market market_;
    std::int64_t last_ = 0;
    std::vector<Trade> batch_;
public:
    explicit TradeTape(Market);
    std::span<const Trade> apply(std::string_view frame);
};

struct FeedHandler {
    std::function<bool(const DepthBook&, BookEvent)> book;
    std::function<void(const Trade&)> trade;
    std::function<void()> disconnected;
};
void okx_feed(const Market&, const FeedHandler&, unsigned retries = 3);
} // namespace dt
