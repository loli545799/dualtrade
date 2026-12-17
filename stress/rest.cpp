#include "venue.hpp"
#include <dualtrade/position.hpp>

namespace lab {
std::string VenueModel::rest(View path,View body) {
    auto ok=[](const std::string& rows) {
        return R"({"code":"0","data":[)"+rows+"]}";
    };
    if (path=="/api/v5/public/time") return ok(R"({"ts":")"+std::to_string(now_ms())+"\"}");
    if (path=="/api/v5/account/config") return ok(R"({"posMode":"net_mode","acctLv":"2"})");
    if (path=="/api/v5/account/balance")
        return ok(R"({"details":[{"ccy":"USDT","availBal":"100000000","cashBal":"100000000"}]})");
    if (path=="/api/v5/trade/cancel-order") {
        auto arg=json::parse(body);
        auto o=find(text(arg,"clOrdId"));
        for (unsigned s=0;s<products.size();++s) {
            auto& p=products[s];
            if (p.market.symbol!=text(arg,"instId")) continue;
            if (auto code=limit(s,true,1))
                return R"({"data":[],"code":")"+std::to_string(code)+"\"}";
            if (!o || o->symbol!=s || o->state==State::rejected) break;
            if (o->state==State::live) p.finish(*o,0);
            return ok(R"({"sCode":"0","ordId":"1","clOrdId":")"+std::string(o->id)+"\"}");
        }
        // A targeted cleanup of an unknown order is ambiguous (local model).
        return R"({"code":"51400","data":[]})";
    }
    for (unsigned s=0;s<products.size();++s) {
        auto& p=products[s];
        auto& m=p.market;
        if (path==m.rules_path())
            return ok(R"({"instType":"SWAP","state":"live","ctType":"linear","settleCcy":"USDT","ctMult":"1","ctVal":"0.01","lotSz":"0.01","minSz":"0.01","maxLmtSz":"1000","tickSz":"0.00000001","instIdCode":)"
                +std::to_string(s+1)+R"(,"instId":")"+m.symbol+R"(","ctValCcy":")"+m.base+"\"}");
        if (path=="/api/v5/account/positions?instId="+m.symbol)
            return ok(R"({"instType":"SWAP","posSide":"net","instId":")"+m.symbol+
                R"(","pos":")"+signed_format(p.position)+"\"}");
        if (path=="/api/v5/trade/orders-pending?instId="+m.symbol+"&limit=100") {
            std::string list;
            for (auto* o:p.live) {
                Buffer data;
                row(data,p,*o);
                if (!list.empty()) list+=',';
                list+=View(data);
            }
            return ok(list);
        }
        auto prefix="/api/v5/trade/order?instId="+m.symbol+"&clOrdId=";
        if (path.starts_with(prefix)) {
            auto o=find(path.substr(prefix.size()));
            // Absence never establishes non-delivery of a published order.
            if (!o || o->symbol!=s || o->state==State::rejected) return R"({"code":"51603","data":[]})";
            Buffer data;
            row(data,p,*o);
            return ok(std::string(data));
        }
    }
    ++errors;
    return R"({"code":"51000","data":[]})";
}
} // namespace lab
