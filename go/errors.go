package openwatch

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Sentinel errors returned by the OpenWatch SDK.
var (
	ErrClosed        = errors.New("openwatch: stream closed")
	ErrInvalidVP9    = errors.New("openwatch: invalid VP9 frame")
	ErrInvalidConfig = errors.New("openwatch: invalid configuration")
	ErrTransport     = errors.New("openwatch: transport error")
	ErrProtocol      = errors.New("openwatch: protocol error")
	ErrQueueFull     = errors.New("openwatch: outbound queue full")
	ErrFrameSkipped  = errors.New("openwatch: frame skipped by max_fps pacing")
)

// ErrorType is the canonical cross-SDK error category defined in spec/protocol/http_errors.json.
type ErrorType string

const (
	ErrorTypeInvalidRequest ErrorType = "invalid_request"
	ErrorTypeAuth           ErrorType = "auth"
	ErrorTypeOutOfCredits   ErrorType = "out_of_credits"
	ErrorTypeNotFound       ErrorType = "not_found"
	ErrorTypeConflict       ErrorType = "conflict"
	ErrorTypeRateLimited    ErrorType = "rate_limited"
	ErrorTypeServerError    ErrorType = "server_error"
	ErrorTypeProtocol       ErrorType = "protocol_error"
	ErrorTypeTransport      ErrorType = "transport"
	ErrorTypeUnknown        ErrorType = "unknown"
)

// HTTPRetryStatuses lists the HTTP status codes eligible for automatic retry
// per spec/protocol/state_machine.json.
var HTTPRetryStatuses = []int{429, 500, 502, 503, 504}

// IsHTTPRetryStatus reports whether status is retryable per spec/protocol/state_machine.json.
func IsHTTPRetryStatus(status int) bool {
	switch status {
	case 429, 500, 502, 503, 504:
		return true
	default:
		return false
	}
}

// ClassifyHTTPError maps an HTTP status and optional body error code to the canonical
// (ErrorType, retryable) pair defined in spec/protocol/http_errors.json.
func ClassifyHTTPError(status int, bodyCode string) (ErrorType, bool) {
	switch status {
	case 400, 422:
		return ErrorTypeInvalidRequest, false
	case 401, 403:
		return ErrorTypeAuth, false
	case 402:
		return ErrorTypeOutOfCredits, false
	case 404:
		return ErrorTypeNotFound, false
	case 409:
		return ErrorTypeConflict, false
	case 429:
		return ErrorTypeRateLimited, true
	case 500, 502, 503, 504:
		return ErrorTypeServerError, true
	}
	if status >= 500 && status <= 599 {
		return ErrorTypeServerError, true
	}
	switch bodyCode {
	case "invalid_request", "validation_error", "bad_request":
		return ErrorTypeInvalidRequest, false
	case "unauthorized", "forbidden":
		return ErrorTypeAuth, false
	case "out_of_credits":
		return ErrorTypeOutOfCredits, false
	case "not_found", "no_such_stream", "unknown_stream":
		return ErrorTypeNotFound, false
	case "already_attached", "conflict":
		return ErrorTypeConflict, false
	case "capacity_exceeded", "rate_limited", "no_room", "too_many_streams":
		return ErrorTypeRateLimited, true
	case "internal_error", "bad_gateway", "service_unavailable", "gateway_timeout", "server_error":
		return ErrorTypeServerError, true
	default:
		return ErrorTypeUnknown, false
	}
}

// ErrorCode represents canonical error codes returned by the Span-03 v2 controller or client transport.
type ErrorCode string

const (
	ErrorCodeUnauthorized    ErrorCode = "unauthorized"
	ErrorCodeNotFound        ErrorCode = "not_found"
	ErrorCodeNoRoom          ErrorCode = "no_room"
	ErrorCodeUnknownModel    ErrorCode = "unknown_model"
	ErrorCodeOutOfCredits    ErrorCode = "out_of_credits"
	ErrorCodeAlreadyAttached ErrorCode = "already_attached"
	ErrorCodeBadFrame        ErrorCode = "bad_frame"
	ErrorCodeBadRequest      ErrorCode = "bad_request"
	ErrorCodeInvalidInput    ErrorCode = "invalid_input"
	ErrorCodeTransport       ErrorCode = "transport"
	ErrorCodeServer          ErrorCode = "server"
)

// ErrorCodeFromAPICode maps a wire API error code string and optional HTTP status to an ErrorCode.
func ErrorCodeFromAPICode(code string, status int) ErrorCode {
	switch code {
	case "unauthorized", "forbidden":
		return ErrorCodeUnauthorized
	case "not_found", "no_such_stream", "unknown_stream":
		return ErrorCodeNotFound
	case "no_room", "too_many_streams", "capacity_exceeded":
		return ErrorCodeNoRoom
	case "unknown_model":
		return ErrorCodeUnknownModel
	case "out_of_credits":
		return ErrorCodeOutOfCredits
	case "already_attached":
		return ErrorCodeAlreadyAttached
	case "bad_frame", "seq_gap":
		return ErrorCodeBadFrame
	case "bad_request", "invalid_request", "validation_error":
		return ErrorCodeBadRequest
	case "internal_error", "bad_gateway", "service_unavailable", "gateway_timeout":
		return ErrorCodeServer
	case "":
		switch {
		case status == 401 || status == 403:
			return ErrorCodeUnauthorized
		case status == 404:
			return ErrorCodeNotFound
		case status == 409:
			return ErrorCodeAlreadyAttached
		case status == 429:
			return ErrorCodeNoRoom
		case status == 402:
			return ErrorCodeOutOfCredits
		case status == 400 || status == 422:
			return ErrorCodeBadRequest
		case status >= 500:
			return ErrorCodeServer
		default:
			return ErrorCode("unknown")
		}
	default:
		return ErrorCode(code)
	}
}

// ErrorCodeFromWSClose maps a Span-03 v2 WebSocket close code to an ErrorCode.
func ErrorCodeFromWSClose(code int) ErrorCode {
	switch code {
	case 4001:
		return ErrorCodeUnauthorized
	case 4004:
		return ErrorCodeNotFound
	case 4009:
		return ErrorCodeAlreadyAttached
	case 4400:
		return ErrorCodeBadFrame
	case 4402:
		return ErrorCodeOutOfCredits
	case 1001, 1005, 1006, 1011, 1012, 1013:
		return ErrorCodeTransport
	default:
		return ErrorCode(fmt.Sprintf("ws_%d", code))
	}
}

// ErrorTypeFromWSClose maps a Span-03 v2 WebSocket close code to its canonical (ErrorType, retryable).
func ErrorTypeFromWSClose(code int) (ErrorType, bool) {
	switch classifyCloseCode(code) {
	case closeActionReconnect:
		return ErrorTypeTransport, true
	case closeActionFatalAuth:
		return ErrorTypeAuth, false
	case closeActionFatalNotFound:
		return ErrorTypeNotFound, false
	case closeActionFatalConflict:
		return ErrorTypeConflict, false
	case closeActionFatalProtocol:
		return ErrorTypeProtocol, false
	case closeActionFatalCredits:
		return ErrorTypeOutOfCredits, false
	default:
		return ErrorTypeUnknown, false
	}
}

// APIError represents an error returned by the OpenWatch HTTP API or WebSocket close code.
type APIError struct {
	Status    int
	WSCode    int
	Code      ErrorCode
	Type      ErrorType
	Message   string
	retryable bool
}

// Retryable reports whether this APIError is transient and eligible for retry.
func (e *APIError) Retryable() bool {
	return e.retryable
}

func (e *APIError) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("openwatch API error [%d %s]: %s", e.Status, e.Code, e.Message)
	}
	if e.WSCode != 0 {
		return fmt.Sprintf("openwatch WS error [%d %s]: %s", e.WSCode, e.Code, e.Message)
	}
	return fmt.Sprintf("openwatch API error [%s]: %s", e.Code, e.Message)
}

// ParseHTTPError parses both v2 flat error bodies ({"error":"no_room","message":"..."})
// and nested legacy error envelopes ({"error":{"code":"...","message":"..."}}).
func ParseHTTPError(status int, body string) *APIError {
	var raw struct {
		Error   json.RawMessage `json:"error"`
		Message string          `json:"message"`
	}
	if err := json.Unmarshal([]byte(body), &raw); err == nil && len(raw.Error) > 0 {
		var codeStr string
		if err := json.Unmarshal(raw.Error, &codeStr); err == nil {
			msg := raw.Message
			if msg == "" {
				msg = codeStr
			}
			errType, retryable := ClassifyHTTPError(status, codeStr)
			return &APIError{
				Status:    status,
				Code:      ErrorCodeFromAPICode(codeStr, status),
				Type:      errType,
				Message:   msg,
				retryable: retryable,
			}
		}
		var nested struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		if err := json.Unmarshal(raw.Error, &nested); err == nil {
			msg := nested.Message
			if msg == "" {
				msg = body
			}
			errType, retryable := ClassifyHTTPError(status, nested.Code)
			return &APIError{
				Status:    status,
				Code:      ErrorCodeFromAPICode(nested.Code, status),
				Type:      errType,
				Message:   msg,
				retryable: retryable,
			}
		}
	}
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		trimmed = fmt.Sprintf("HTTP %d", status)
	} else if len(trimmed) > 300 {
		trimmed = trimmed[:300]
	}
	errType, retryable := ClassifyHTTPError(status, "")
	return &APIError{
		Status:    status,
		Code:      ErrorCodeFromAPICode("", status),
		Type:      errType,
		Message:   trimmed,
		retryable: retryable,
	}
}
