#include "adapter_support.hpp"
#include <openssl/core_names.h>
#include <openssl/evp.h>
#include <algorithm>
#include <memory>

namespace dt {
namespace protocol {
using MacContext = std::unique_ptr<EVP_MAC_CTX, decltype(&EVP_MAC_CTX_free)>;
MacContext make_context() {
    std::unique_ptr<EVP_MAC, decltype(&EVP_MAC_free)> hmac(
        EVP_MAC_fetch(nullptr, "HMAC", nullptr), EVP_MAC_free);
    require(hmac != nullptr, "HMAC unavailable");
    MacContext ctx(EVP_MAC_CTX_new(hmac.get()), EVP_MAC_CTX_free);
    char algorithm[] = "SHA256";
    OSSL_PARAM params[]{OSSL_PARAM_construct_utf8_string(OSSL_MAC_PARAM_DIGEST, algorithm, 0),
                        OSSL_PARAM_construct_end()};
    require(ctx && EVP_MAC_CTX_set_params(ctx.get(), params) == 1, "HMAC configuration failed");
    return ctx;
}
Digest mac(std::string_view secret, std::string_view data) {
    // Reuse provider setup per worker, but always install the current account's key.
    thread_local auto ctx = make_context();
    Digest bytes;
    size_t length{};
    require(EVP_MAC_init(ctx.get(), reinterpret_cast<const unsigned char*>(secret.data()), secret.size(), nullptr) == 1
        && EVP_MAC_update(ctx.get(), reinterpret_cast<const unsigned char*>(data.data()), data.size()) == 1
        && EVP_MAC_final(ctx.get(), bytes.data(), &length, bytes.size()) == 1 && length == bytes.size(),
        "HMAC failed");
    return bytes;
}
bool valid_header(const std::string& s) {
    return !s.empty() && s.size() <= 512 && std::all_of(s.begin(), s.end(),
        [](unsigned char c) { return c >= 33 && c <= 126; });
}

} // namespace protocol

Request sign(const Market& market, const Keys& keys, Action a, const Order& order, std::int64_t ms) {
    require(!market.live_data(), "live data cannot sign requests");
    require(protocol::valid_header(keys.key) && !keys.secret.empty(), "missing or invalid demo API key/secret");
    if (market.traits().passphrase)
        require(protocol::valid_header(keys.passphrase), "missing or invalid demo passphrase");
    require(ms > 0, "bad timestamp");
    switch (a) {
        case Action::pending: require(market.adapter().pending, "pending orders unsupported"); break;
        case Action::account: break;
        case Action::positions: require(market.traits().separate_positions, "positions request unsupported"); break;
        case Action::mode: require(market.traits().perpetual, "position mode requires perpetual"); break;
        case Action::place:
            require(!name(order.type).empty() && (okx(market) || order.type==OrderType::post_only),
                    "unsupported order type");
            require((order.side == Side::buy || order.side == Side::sell) &&
                    order.price > 0 && order.size > 0 && (!order.reduce_only || market.traits().perpetual),
                    "invalid post-only order");
            [[fallthrough]];
        case Action::cancel:
        case Action::query: check_id(order.id); break;
        default: throw std::invalid_argument("unsupported order operation");
    }
    return market.adapter().sign(market,keys,a,order,ms);
}

std::string_view name(State s) {
    switch (s) {
        case State::unknown: return "unknown";
        case State::accepted: return "accepted";
        case State::live: return "live";
        case State::partial: return "partial";
        case State::filled: return "filled";
        case State::canceled: return "canceled";
        case State::expired: return "expired";
        case State::rejected: return "rejected";
    }
    throw std::invalid_argument("invalid order state");
}
bool terminal(State s) {
    return s == State::filled || s == State::canceled || s == State::expired || s == State::rejected;
}

std::optional<State> try_state(std::string_view s) {
    if (s == "NEW" || s == "live") return State::live;
    if (s == "PARTIALLY_FILLED" || s == "partially_filled") return State::partial;
    if (s == "FILLED" || s == "filled") return State::filled;
    if (s == "CANCELED" || s == "canceled" || s == "mmp_canceled") return State::canceled;
    if (s == "EXPIRED" || s == "EXPIRED_IN_MATCH") return State::expired;
    if (s == "REJECTED") return State::rejected;
    return {};
}
State parse_state(std::string_view s) {
    if (auto state=try_state(s)) return *state;
    throw ApiError("unrecognized order state");
}

void check_account(const Market& m, Action a, const Reply& reply) {
    require(a==Action::account || (a==Action::mode && m.traits().perpetual), "invalid account operation");
    m.adapter().account(m,a,reply);
}
void check_account(Venue v, Action a, const Reply& reply) { check_account(Market(v),a,reply); }

Report parse_report(const Market& m, Action action, const Order& o, const Reply& reply) {
    require(action==Action::place || action==Action::cancel || action==Action::query, "invalid report operation");
    auto report=m.adapter().report(m,action,o,reply);
    require(report.filled>=0 && (!o.size || (report.filled <= o.size &&
            (report.state != State::filled || report.filled == o.size))), "inconsistent fill size");
    return report;
}
} // namespace dt
