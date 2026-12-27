#pragma once
// Standalone probe. These allocation overrides are never linked into the gateway.
#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <new>

namespace {
struct Count { std::size_t calls{}, bytes{}; };
thread_local Count* measuring{};

void* allocate(std::size_t n, std::size_t alignment=0) {
    void* p{};
    n=std::max<std::size_t>(1,n);
    if (!alignment) p=std::malloc(n);
    else if (::posix_memalign(&p,alignment,n)) p=nullptr;
    if (!p) throw std::bad_alloc();
    if (measuring) {
        ++measuring->calls;
        measuring->bytes+=n;
    }
    return p;
}
}

void* operator new(std::size_t n) { return allocate(n); }
void* operator new[](std::size_t n) { return allocate(n); }
void* operator new(std::size_t n,std::align_val_t a) { return allocate(n,std::size_t(a)); }
void* operator new[](std::size_t n,std::align_val_t a) { return allocate(n,std::size_t(a)); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p,std::size_t) noexcept { std::free(p); }
void operator delete[](void* p,std::size_t) noexcept { std::free(p); }
void operator delete(void* p,std::align_val_t) noexcept { std::free(p); }
void operator delete[](void* p,std::align_val_t) noexcept { std::free(p); }
void operator delete(void* p,std::size_t,std::align_val_t) noexcept { std::free(p); }
void operator delete[](void* p,std::size_t,std::align_val_t) noexcept { std::free(p); }

namespace {
template<class F> void count(Count& stats,F fn) {
    struct Reset { ~Reset() { measuring=nullptr; } } reset;
    measuring=&stats;
    fn();
}

} // namespace
