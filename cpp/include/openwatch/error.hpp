#pragma once

#include <respan/span03/error.hpp>

namespace openwatch {
using respan::span03::ErrorCode;
using respan::span03::is_retryable_http_status;
using respan::span03::error_type_name;
using OpenWatchError = respan::span03::SpanError;
namespace detail {
using respan::span03::detail::CloseAction;
using respan::span03::detail::classify_close_code;
} // namespace detail
} // namespace openwatch
