#pragma once

#include "openwatch/error.hpp"
#include <string>

namespace openwatch {

enum class CloseAction {
    CleanEnd,
    Reconnect,
    FatalAuth,
    FatalNotFound,
    FatalConflict,
    FatalProtocol,
    FatalCredits,
};

inline CloseAction classify_close_code(int code) noexcept {
    if (detail::retryable_close(code)) return CloseAction::Reconnect;
    switch (code) {
        case 1000:
            return CloseAction::CleanEnd;
        case 4001:
            return CloseAction::FatalAuth;
        case 4004:
            return CloseAction::FatalNotFound;
        case 4009:
            return CloseAction::FatalConflict;
        case 4400:
            return CloseAction::FatalProtocol;
        case 4402:
            return CloseAction::FatalCredits;
        default:
            return CloseAction::FatalProtocol;
    }
}

inline bool is_retryable_close_code(int code) noexcept {
    return classify_close_code(code) == CloseAction::Reconnect;
}

inline std::string close_action_to_string(CloseAction action) {
    switch (action) {
        case CloseAction::CleanEnd:      return "clean_end";
        case CloseAction::Reconnect:     return "reconnect";
        case CloseAction::FatalAuth:     return "fatal_auth";
        case CloseAction::FatalNotFound: return "fatal_not_found";
        case CloseAction::FatalConflict: return "fatal_conflict";
        case CloseAction::FatalProtocol: return "fatal_protocol";
        case CloseAction::FatalCredits:  return "fatal_credits";
    }
    return "fatal_protocol";
}

inline ErrorCode error_code_from_ws_close(int code) {
    switch (classify_close_code(code)) {
        case CloseAction::FatalAuth: return ErrorCode::Unauthorized;
        case CloseAction::FatalNotFound: return ErrorCode::NotFound;
        case CloseAction::FatalConflict: return ErrorCode::AlreadyAttached;
        case CloseAction::FatalProtocol: return code == 4400 ? ErrorCode::BadFrame : ErrorCode::Protocol;
        case CloseAction::FatalCredits: return ErrorCode::OutOfCredits;
        case CloseAction::Reconnect: return ErrorCode::Transport;
        default: return ErrorCode::Other;
    }
}

} // namespace openwatch
