#pragma once

#include <chrono>
#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace dt {
// Venue values identify the existing CLI registrations and on-disk recordings.
// Keep them stable. Economic identity is independent of the feed connection.
enum class Venue : unsigned { binance_spot, binance_um, okx_spot, okx_swap };
enum class ExchangeId { custom, binance, okx };
enum class ProductType { spot, linear_perpetual };
enum class OrderSupport { post_only, limit_ioc_fok };
extern const std::span<const Venue> venues;
std::string_view name(Venue v);
constexpr bool okx(Venue v) { return v == Venue::okx_spot || v == Venue::okx_swap; }
bool swap(Venue v);

struct PublicEndpoints {
    std::string_view rest, ws, port;
};
struct ExchangeTraits {
    Venue id;
    std::string_view name, rest_host, ws_host, key_prefix;
    bool perpetual, passphrase;
    std::string_view content_type;
    std::string_view demo_header{}, demo_value{};
    bool separate_positions{};
    PublicEndpoints live{};
    ExchangeId exchange{ExchangeId::custom};
    OrderSupport orders{OrderSupport::post_only};
    std::string_view quote_currency{"USDT"};
    constexpr ProductType product() const noexcept {
        return perpetual ? ProductType::linear_perpetual : ProductType::spot;
    }
};
struct ExchangeOps;
template<class...> struct ExchangeRegistry;

// Value identity for quotes and prints. The registration has static lifetime;
// the base is copied, so a frame decoded with a temporary Market stays valid.
struct InstrumentKey {
    const ExchangeOps* exchange{};
    std::array<char,20> base{};
    bool live_data{};
    bool operator==(const InstrumentKey&) const = default;
};

struct Market {
private:
    template<class...> friend struct ExchangeRegistry;
    const ExchangeOps* const exchange_;
    InstrumentKey key_{};
    Market(const ExchangeOps&, std::string);
public:
    const Venue venue;
    const std::string base, symbol;
    explicit Market(Venue venue, std::string base = "BTC");
    const ExchangeOps& adapter() const noexcept { return *exchange_; }
    const ExchangeTraits& traits() const noexcept;
    ExchangeId exchange() const noexcept { return traits().exchange; }
    ProductType product() const noexcept { return traits().product(); }
    bool perpetual() const noexcept { return product()==ProductType::linear_perpetual; }
    std::string_view quote_currency() const noexcept { return traits().quote_currency; }
    bool supports_limit_orders() const noexcept;
    bool supports_trading() const noexcept;
    const InstrumentKey& key() const noexcept { return key_; }
    Market public_feed() const;
    bool live_data() const noexcept { return key_.live_data; }
    // For grouping instruments only. Order validation must use the exact
    // registered source and environment below, even across identical symbols.
    bool same_security(const Market& other) const noexcept;
    bool same_instrument(const Market& other) const noexcept {
        return key_==other.key_ && symbol==other.symbol;
    }
    std::string host() const;
    std::string ws_host() const;
    std::string ws_port() const;
    std::string ws_path() const;
    std::string subscription() const;
    std::string time_path() const;
    std::string rules_path() const;
    std::string quote_path() const;
};

using Fixed = std::int64_t;
constexpr Fixed unit = 100'000'000;
enum class AmountError { none, invalid, overflow };
AmountError parse_amount(std::string_view,Fixed&) noexcept;
enum class WireStatus { ok, control, malformed, gap };
Fixed decimal(std::string_view text);
std::string format(Fixed value);
using Clock = std::chrono::steady_clock;
std::int64_t now_ms();

struct Quote {
    Fixed bid{}, ask{}, bid_size{}, ask_size{};
    std::uint64_t sequence{};
    Clock::time_point received{};
    std::int64_t exchange_ms{};
    InstrumentKey source{};
};
struct Rules {
    Fixed tick{}, step{}, min_qty{}, max_qty{}, min_px{}, max_px{};
    Fixed min_notional{}, max_notional{}, contract = unit;
    std::int64_t inst_id_code{};
    bool operator==(const Rules&) const = default;
};
std::int64_t server_time(Venue, std::string_view);
std::int64_t server_time(const Market&, std::string_view);
Rules parse_rules(const Market&, std::string_view);
WireStatus try_quote(const Market&,std::string_view,Quote&);
Quote parse_quote(const Market&, std::string_view);
std::optional<Quote> parse_frame(const Market&, std::string_view);
} // namespace dt
