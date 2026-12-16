#pragma once
#include "orders.hpp"
#include <span>

namespace dt {
struct JournalRecord {
    std::string id;
    std::string event;
    Fixed filled{};
};

// Prepare durable client IDs before waiting for a market event. A reservation
// with no recorded outcome is resolved by querying that ID, never by replay.
class Journal {
    Market market_;
    std::string path_;
public:
    explicit Journal(Market m, std::string path = "demo.journal")
        : market_(std::move(m)), path_(std::move(path)) {}
    const Market& market() const noexcept { return market_; }
    std::vector<JournalRecord> unresolved() const;
    std::vector<std::string> reserve(size_t count) const;
    void append(std::span<const JournalRecord> records) const;
    void record(const std::string& id, std::string_view event, Fixed filled = 0) const;
};
} // namespace dt
