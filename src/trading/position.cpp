#include "dualtrade/position.hpp"

namespace dt {
PositionBook PositionBook::snapshot(const Market& m,const AccountSnapshot& data) {
    PositionBook result;
    if (m.perpetual()) {
        if (data.positions.size()>1) throw ApiError("expected net mode");
        for (const auto& p:data.positions) {
            if (p.symbol!=m.symbol || p.unit!=PositionUnit::contracts ||
                !accounting_amount(p.quantity,result.net) ||
                (result.net && (!accounting_amount(p.average,result.average) || result.average<=0)))
                throw ApiError("invalid net position");
        }
    } else for (const auto& b:data.balances) if (b.asset==m.base) {
        if (!b.wallet || !accounting_amount(*b.wallet,result.net)) throw ApiError("invalid spot wallet");
        result.basis_known=!result.net;
    }
    return result;
}
} // namespace dt
