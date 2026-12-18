package openwatch

// closeAction describes how the SDK must react to a Span-03 v2 WebSocket close code.
type closeAction string

const (
	closeActionCleanEnd      closeAction = "clean_end"
	closeActionReconnect     closeAction = "reconnect"
	closeActionFatalAuth     closeAction = "fatal_auth"
	closeActionFatalNotFound closeAction = "fatal_not_found"
	closeActionFatalConflict closeAction = "fatal_conflict"
	closeActionFatalProtocol closeAction = "fatal_protocol"
	closeActionFatalCredits  closeAction = "fatal_credits"
)

// Retryable reports whether the close action permits automatic reconnection.
func (a closeAction) Retryable() bool {
	return a == closeActionReconnect
}

// classifyCloseCode classifies a WebSocket close code according to the canonical
// Span-03 v2 close code policy (spec/protocol/close_codes.json).
func classifyCloseCode(code int) closeAction {
	switch code {
	case 1000:
		return closeActionCleanEnd
	case 1001, 1005, 1006, 1011, 1012, 1013:
		return closeActionReconnect
	case 4001:
		return closeActionFatalAuth
	case 4004:
		return closeActionFatalNotFound
	case 4009:
		return closeActionFatalConflict
	case 4400:
		return closeActionFatalProtocol
	case 4402:
		return closeActionFatalCredits
	default:
		return closeActionFatalProtocol
	}
}
