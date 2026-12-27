#pragma once
#include <stdexcept>

namespace dt {
struct ApiError : std::runtime_error {
    using std::runtime_error::runtime_error;
};
struct Throttled : ApiError { using ApiError::ApiError; };
struct Refused : ApiError { using ApiError::ApiError; };
} // namespace dt
