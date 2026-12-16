#pragma once
#include "dualtrade/gateway.hpp"

namespace fixtures {
using namespace dt;
inline constexpr Venue fixture_venues[]{Venue::binance_spot,Venue::binance_um,Venue::okx_spot,Venue::okx_swap};
inline const Keys keys{"testKey", "testSecret", "testPhrase"};
inline const std::string id = "dt" + std::string(24, 'a');
inline constexpr auto stamp = 1700000000123LL;
inline constexpr std::string_view spot_frame =
    R"({"u":4840175,"s":"BTCUSDT","b":"46807.74000000","B":"11.01548000","a":"46807.75000000","A":"0.74934000"})";
inline constexpr std::string_view um_frame =
    R"({"e":"bookTicker","u":504006143128,"s":"BTCUSDT","ps":"BTCUSDT","b":"46847.30","B":"2.2275","a":"46853.00","A":"20.9816","T":1797241346782,"E":1797241346782,"st":1})";
inline constexpr std::string_view okx_frame =
    R"({"arg":{"channel":"bbo-tbt","instId":"BTC-USDT"},"data":[{"asks":[["46813.6","2.61071197","0","2"]],"bids":[["46813.5","5.22144122","0","1"]],"ts":"1797241367103","seqId":345044271}]})";
inline constexpr std::string_view swap_frame =
    R"({"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["46790.6","0.25","0","2"]],"bids":[["46790.5","0.06","0","2"]],"ts":"1797241367103","seqId":2108456488}]})";
inline constexpr std::string_view frames[]{spot_frame, um_frame, okx_frame, swap_frame};
inline constexpr std::string_view rules[]{
    R"({"symbols":[{"symbol":"BTCUSDT","baseAsset":"BTC","quoteAsset":"USDT","status":"TRADING","isSpotTradingAllowed":true,"filters":[{"filterType":"PRICE_FILTER","minPrice":"0.01","maxPrice":"1000000","tickSize":"0.01"},{"filterType":"LOT_SIZE","minQty":"0.00001","maxQty":"9000","stepSize":"0.00001"},{"filterType":"NOTIONAL","minNotional":"5","maxNotional":"9000000"}]}]})",
    R"({"symbols":[{"symbol":"BTCUSDT","baseAsset":"BTC","quoteAsset":"USDT","status":"TRADING","contractType":"PERPETUAL","marginAsset":"USDT","filters":[{"filterType":"PRICE_FILTER","minPrice":"261.1","maxPrice":"809484","tickSize":"0.10"},{"filterType":"LOT_SIZE","minQty":"0.0001","maxQty":"1000","stepSize":"0.0001"},{"filterType":"MIN_NOTIONAL","notional":"50"}]}]})",
    R"({"code":"0","data":[{"instType":"SPOT","instId":"BTC-USDT","state":"live","baseCcy":"BTC","quoteCcy":"USDT","tickSz":"0.1","lotSz":"0.00000001","maxLmtSz":"999999999999","maxLmtAmt":"20000000","minSz":"0.00002"}]})",
    R"({"code":"0","data":[{"instType":"SWAP","instId":"BTC-USDT-SWAP","state":"live","settleCcy":"USDT","ctType":"linear","ctMult":"1","ctValCcy":"BTC","ctVal":"0.01","tickSz":"0.01","lotSz":"0.01","maxLmtSz":"100000000","minSz":"0.01"}]})"
};
inline int idx(Venue v) { return static_cast<int>(v); }
inline Quote quote(Venue v) { return parse_frame(Market(v), frames[idx(v)]).value(); }
inline Rules filters(Venue v) { return parse_rules(Market(v), rules[idx(v)]); }
} // namespace fixtures
