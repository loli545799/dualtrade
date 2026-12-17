#pragma once
#include "exchange.hpp"

namespace dt {
struct BinanceProtocol {
    static std::string symbol(std::string_view, const ExchangeTraits&);
    static std::string path(const Market&, Endpoint);
    static std::int64_t time(std::string_view);
    static Rules rules(const Market&, std::string_view);
    static Quote quote(const Market&, std::string_view);
    static std::optional<Quote> frame(const Market&, std::string_view);
    static Request sign(const Market&, const Keys&, Action, const Order&, std::int64_t);
    static Report report(const Market&, Action, const Order&, const Reply&);
    static void account(const Market&, Action, const Reply&);
    static AccountSnapshot snapshot(const Market&, const Reply&, const Reply*);
};
struct BinanceSpot : BinanceProtocol {
    static constexpr ExchangeTraits traits{Venue::binance_spot,"binance-spot","testnet.binance.vision",
        "stream.testnet.binance.vision","DT_BINANCE_SPOT_TESTNET_",false,false,
        "application/x-www-form-urlencoded",{},{},false,{"api.binance.com","stream.binance.com","9443"}};
};
struct BinanceUm : BinanceProtocol {
    static constexpr ExchangeTraits traits{Venue::binance_um,"binance-um","demo-fapi.binance.com",
        "demo-fstream.binance.com","DT_BINANCE_UM_DEMO_",true,false,"application/x-www-form-urlencoded",
        {},{},false,{"fapi.binance.com","fstream.binance.com","443"}};
};

struct OkxSessions;
struct OkxProtocol {
    using Sessions=OkxSessions;
    static std::string symbol(std::string_view, const ExchangeTraits&);
    static std::string path(const Market&, Endpoint);
    static std::int64_t time(std::string_view);
    static Rules rules(const Market&, std::string_view);
    static Quote quote(const Market&, std::string_view);
    static std::optional<Quote> frame(const Market&, std::string_view);
    static Request sign(const Market&, const Keys&, Action, const Order&, std::int64_t);
    static Report report(const Market&, Action, const Order&, const Reply&);
    static void account(const Market&, Action, const Reply&);
    static AccountSnapshot snapshot(const Market&, const Reply&, const Reply*);
    static void pending(const Market&, OrderManager&, const Reply&, const OnOrder&);
};
// Verified 2026-12-17: wss://ws.okx.com/ws/v5/public uses 443 (also /ws/v5/business).
// https://www.okx.com/docs-v5/en/#overview-production-trading-services
// https://www.okx.com/docs-v5/log_en/#websocket-port-8443-discontinuation
struct OkxSpot : OkxProtocol {
    static constexpr ExchangeTraits traits{Venue::okx_spot,"okx-spot","www.okx.com","wspap.okx.com",
        "DT_OKX_DEMO_",false,true,"application/json","x-simulated-trading","1",false,
        {"www.okx.com","ws.okx.com","443"}};
};
struct OkxSwap : OkxProtocol {
    static constexpr ExchangeTraits traits{Venue::okx_swap,"okx-swap","www.okx.com","wspap.okx.com",
        "DT_OKX_DEMO_",true,true,"application/json","x-simulated-trading","1",true,
        {"www.okx.com","ws.okx.com","443"}};
};

using Exchanges=ExchangeRegistry<BinanceSpot,BinanceUm,OkxSpot,OkxSwap>;
inline bool okx(const Market& m) noexcept {
    return &m.adapter()==&exchange_ops<OkxSpot> || &m.adapter()==&exchange_ops<OkxSwap>;
}
} // namespace dt
