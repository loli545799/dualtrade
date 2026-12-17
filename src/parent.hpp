#pragma once
#include "dualtrade/strategy.hpp"
#include <ostream>

namespace dt::strategy {
struct Plan {
    enum Kind { wait,place,cancel } action{};
    ChildRequest order{};
    unsigned slice{};
};
struct Parent {
    ParentRequest request{};
    Phase phase{Phase::pending};
    Reason reason{};
    Id child{};
    Fixed filled{},working{},fee{},price{};
    __int128_t value{};
    unsigned children{},cancels{},slice{};
    Time retry{};
    boost::static_string<20> fee_ccy{};

    ParentEvent event(ParentKind kind) const noexcept;
    void stop(Reason) noexcept;
    Plan plan(Time,const Quote&,const Rules&,bool ready=true) noexcept;
    void placed(Id,const Plan&) noexcept;
    bool update(Id,const Report& previous,const Report& current) noexcept;
    void print(std::ostream&,std::string_view) const;
};
template<class T> concept Schedule=requires(const Parent& p,Time t,const Quote& q,const Rules& r) {
    {T::next(p,t,q,r)} noexcept -> std::same_as<Plan>;
};
struct Twap {static Plan next(const Parent&,Time,const Quote&,const Rules&) noexcept;};
struct Iceberg {static Plan next(const Parent&,Time,const Quote&,const Rules&) noexcept;};
static_assert(Schedule<Twap> && Schedule<Iceberg>);

class Parents {
    std::array<Parent,safety::parents> pool_{};
    unsigned count_{};
public:
    std::span<Parent> all() noexcept {return {pool_.data(),count_};}
    Parent* find(Id id) noexcept {
        for (auto& item:all()) if (item.request.id==id) return &item;
        return nullptr;
    }
    Parent* submit(const ParentRequest&,const Quote&,const Rules&,Time) noexcept;
};
} // namespace dt::strategy
