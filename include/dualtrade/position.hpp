#pragma once
#include <dualtrade/trading/order_state.hpp>
#include "trading/account.hpp"
#include "core/errors.hpp"
#include <algorithm>

namespace dt {
// Prices and signed account fields may carry more precision than the lot.
// Round toward zero only for reporting. Never round an order quantity.
inline bool accounting_amount(std::string_view s,Fixed& out) noexcept {
    bool negative=s.starts_with('-');
    if (negative) s.remove_prefix(1);
    auto dot=s.find('.');
    if (dot!=s.npos && s.size()>dot+9) {
        if (s.substr(dot+9).find_first_not_of("0123456789")!=s.npos) return false;
        s=s.substr(0,dot+9);
    }
    if (parse_amount(s,out)!=AmountError::none) return false;
    if (negative) out=-out;
    return true;
}
inline std::string signed_format(Fixed value) {
    if (value==INT64_MIN) return "-92233720368.54775808";
    return value<0 ? "-"+format(-value) : format(value);
}

struct ExecutionDelta {
    Fixed size{},price{},fee{};
    __int128_t value{};
    bool derived{};
};
inline std::optional<ExecutionDelta> execution_delta(const Report& from,const Report& to) noexcept {
    if (from.filled<0 || to.filled<=from.filled) return {};
    ExecutionDelta d;
    d.size=to.filled-from.filled;
    if (__builtin_sub_overflow(to.fee,from.fee,&d.fee)) return {};
    auto value=[](const Report& r){return r.value ? r.value : __int128_t(r.average)*r.filled;};
    d.derived=to.fill_size!=d.size || to.fill_price<=0;
    if (d.derived && (to.average<=0 || (from.filled && from.average<=0))) return {};
    d.value=value(to)-value(from);
    if (!d.derived && (d.value<=0 || !to.average || (from.filled && !value(from))))
        d.value=__int128_t(to.fill_price)*d.size;
    if (d.value<=0 || d.value/d.size>INT64_MAX) return {};
    d.price=d.derived ? Fixed(d.value/d.size) : to.fill_price;
    if (d.price<=0) return {};
    return d;
}

// Net mode. Fees remain in their own currency. A spot base fee also
// changes wallet inventory. P&L is gross of fees in the quote currency.
struct PositionBook {
    Fixed net{},average{},realized{},quote_fees{},base_fees{};
    bool basis_known=true;
    static PositionBook snapshot(const Market&,const AccountSnapshot&);
    bool apply_fill(const Market& market,Side side,const ExecutionDelta& d,Fixed contract,
                    std::string_view fee_currency) noexcept {
        const bool base=fee_currency==market.base && !market.perpetual();
        if (d.fee && !base && fee_currency!=market.quote_currency()) return false;
        return apply(side,d,contract,base);
    }
    bool apply(Side side,const ExecutionDelta& d,Fixed contract,bool base_fee=false) noexcept {
        using I=__int128_t;
        if (d.price<=0 || d.size<=0 || contract<=0 || net==INT64_MIN) return false;
        auto next=*this;
        I qty=I(d.size)+(base_fee ? (side==Side::buy ? I(d.fee) : -I(d.fee)) : 0);
        auto& fees=base_fee ? next.base_fees : next.quote_fees;
        I change=side==Side::buy ? qty : -qty;
        if (qty<=0 || qty>INT64_MAX || I(net)+change>INT64_MAX || I(net)+change<=INT64_MIN ||
            __builtin_add_overflow(fees,d.fee,&fees)) return false;
        next.net=Fixed(net+change);
        Fixed held=net<0 ? -net : net;
        if (!net || (net>0)==(change>0)) {
            next.average=Fixed((I(average)*held+I(d.price)*qty)/(held+qty));
        } else {
            I pnl=I(net>0 ? d.price-average : average-d.price)*std::min<I>(qty,held);
            if (__builtin_mul_overflow(pnl,I(contract),&pnl)) return false;
            pnl=pnl/(I(unit)*unit)+realized;
            if (pnl>INT64_MAX || pnl<INT64_MIN) return false;
            if (basis_known) next.realized=Fixed(pnl);
            if (qty>=held) {
                next.average=next.net ? d.price : 0;
                next.basis_known=true;
            }
        }
        *this=next;
        return true;
    }
};
} // namespace dt
