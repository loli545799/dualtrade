#pragma once
#include "orders.hpp"
#include "market/book.hpp"

namespace dt {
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
