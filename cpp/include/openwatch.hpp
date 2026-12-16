#pragma once

#include "openwatch/client.hpp"
#include "openwatch/close_codes.hpp"
#include "openwatch/engine.hpp"
#include "openwatch/error.hpp"
#include "openwatch/replay_buffer.hpp"
#include "openwatch/version.hpp"
#include "openwatch/vp9.hpp"
#include "openwatch/vp9_source.hpp"

#include <string>

namespace openwatch {

inline std::string version() {
    return OPENWATCH_VERSION;
}

} // namespace openwatch
