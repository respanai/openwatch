package openwatch

// CloseAction describes how the SDK must react to a Span-03 v2 WebSocket close code.
type CloseAction string

const (
	CloseActionCleanEnd      CloseAction = "clean_end"
	CloseActionReconnect     CloseAction = "reconnect"
	CloseActionFatalAuth     CloseAction = "fatal_auth"
	CloseActionFatalNotFound CloseAction = "fatal_not_found"
	CloseActionFatalConflict CloseAction = "fatal_conflict"
	CloseActionFatalProtocol CloseAction = "fatal_protocol"
	CloseActionFatalCredits  CloseAction = "fatal_credits"
	CloseActionFatalUnknown  CloseAction = "fatal_unknown"
)

// Retryable reports whether the close action permits automatic reconnection.
func (a CloseAction) Retryable() bool {
	return a == CloseActionReconnect
}

// ClassifyCloseCode classifies a WebSocket close code according to the canonical
// Span-03 v2 close code policy (spec/protocol/close_codes.json).
func ClassifyCloseCode(code int) CloseAction {
	switch code {
	case 1000:
		return CloseActionCleanEnd
	case 1001, 1005, 1006, 1011, 1012, 1013:
		return CloseActionReconnect
	case 4001:
		return CloseActionFatalAuth
	case 4004:
		return CloseActionFatalNotFound
	case 4009:
		return CloseActionFatalConflict
	case 4400:
		return CloseActionFatalProtocol
	case 4402:
		return CloseActionFatalCredits
	default:
		return CloseActionFatalUnknown
	}
}
