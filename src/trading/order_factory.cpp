#include <dualtrade/trading/order_factory.hpp>
#include <dualtrade/risk/admission.hpp>
#include <boost/multiprecision/cpp_int.hpp>
#include <openssl/rand.h>
#include <algorithm>

namespace dt {
using Wide = boost::multiprecision::int256_t;

static void check(bool valid, const char* reason) {
    if (!valid) throw std::invalid_argument(reason);
}

ClientId make_client_id() {
    unsigned char bytes[12];
    if (RAND_bytes(bytes, sizeof bytes) != 1) throw std::runtime_error("order ID generation failed");
    constexpr char hex[] = "0123456789abcdef";
    ClientId id = "dt";
    id.reserve(26);
    for (auto b : bytes) {
        id += hex[b >> 4];
        id += hex[b & 15];
    }
    return id;
}

Order sample_order(const Market& m, const Rules& r, const Quote& q, ClientId id) {
    check(r.tick > 0 && r.step > 0 && r.contract > 0 && q.bid > 0, "invalid instrument");
    const auto px = Fixed(Wide(q.bid) * 99 / 100 / r.tick * r.tick);
    check(px > 0, "sample price too low");
    const auto per_lot = Wide(px) * r.step * r.contract;
    const auto target = Wide(std::max(r.min_notional, 5 * unit)) * unit * unit;
    const auto lots = std::max((target + per_lot - 1) / per_lot,
                               (Wide(r.min_qty) + r.step - 1) / r.step);
    check(lots * r.step <= r.max_qty, "sample size too large");
    Order o{std::move(id), Side::buy, px, Fixed(lots * r.step)};
    check_order(m, o, r, q);
    return o;
}
} // namespace dt
