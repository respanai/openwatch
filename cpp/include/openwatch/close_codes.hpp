#pragma once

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
    FatalOther,
};

inline CloseAction classify_close_code(int code) noexcept {
    switch (code) {
        case 1000:
            return CloseAction::CleanEnd;
        case 1001:
        case 1005:
        case 1006:
        case 1011:
        case 1012:
        case 1013:
            return CloseAction::Reconnect;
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
            return CloseAction::FatalOther;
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
        case CloseAction::FatalOther:    return "fatal_other";
    }
    return "fatal_other";
}

} // namespace openwatch
