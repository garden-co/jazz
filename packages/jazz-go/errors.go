package jazz

import (
	"encoding/json"
	"errors"
	"strings"
)

// The kinds of error Jazz returns, for errors.Is. Each is wrapped in a
// *Error with the details (errors.As). Context errors stay ctx.Err().
var (
	// ErrClosed: the DB (or the subscription's DB) is closed.
	ErrClosed = errors.New("jazz: closed")
	// ErrRefused: the input is invalid (a value, a query, a config).
	ErrRefused = errors.New("jazz: refused")
	// ErrPermission: the app's permissions refuse it.
	ErrPermission = errors.New("jazz: not permitted")
	// ErrNotSupported: Jazz can't do it (yet).
	ErrNotSupported = errors.New("jazz: not supported yet")
	// ErrConflict: a serializable transaction conflicted; retry it.
	ErrConflict = errors.New("jazz: conflict")
	// ErrOutcomeUnknown: a write waited on may have been applied, or is
	// saved here and waits to be sent: nothing refused it. Read its row
	// before making it again.
	ErrOutcomeUnknown = errors.New("jazz: outcome unknown")
	// ErrIO: storage or the network failed.
	ErrIO = errors.New("jazz: i/o")
	// ErrNoAccount: ForUser's user has no account yet (a backend client
	// never creates one).
	ErrNoAccount = errors.New("jazz: no account")
	// ErrReplaced: a Session's DB whose user changed; get the new one.
	ErrReplaced = errors.New("jazz: replaced")
	// ErrNoUser: a Session has no one signed in (Error.SessionStatus).
	ErrNoUser = errors.New("jazz: no user")
	// ErrBundleMismatch: ForUser on a trusted backend client whose
	// Config.Permissions isn't the bundle the main backend serves
	// (Error.OwnBundle, Error.ServedBundle): deploy the same
	// jazz.permissions.json to both.
	ErrBundleMismatch = errors.New("jazz: permissions bundle mismatch")
	// ErrUnsynced: Shutdown closed with writes the server hadn't accepted
	// (memory storage, where they are lost); Error.Pending counts them.
	ErrUnsynced = errors.New("jazz: unsynced writes")
)

// Kinds of Error.
const (
	KindClosed         = "closed"
	KindRefused        = "refused"
	KindPermission     = "permission"
	KindNotSupported   = "notSupported"
	KindConflict       = "conflict"
	KindOutcomeUnknown = "outcomeUnknown"
	KindIO             = "io"
	KindNoAccount      = "noAccount"
	KindUnsynced       = "unsynced"
	KindBundleMismatch = "bundleMismatch"
	KindReplaced       = "replaced"
	KindNoUser         = "noUser"
)

// Error is what Jazz refused or failed at.
type Error struct {
	// Kind is one of the Kind constants.
	Kind    string
	Message string
	// Code identifies an encryption failure, if present.
	Code string
	// Table and Column name what the error is about, where known.
	Table, Column string
	// UserID is the user a KindNoAccount error is about.
	UserID string
	// Pending is how many writes a KindUnsynced close lost.
	Pending int
	// SessionStatus is where a KindNoUser session is.
	SessionStatus SessionPhase
	// OwnBundle and ServedBundle are a KindBundleMismatch's permissions
	// bundle ids: this client's, and the one the main backend serves.
	OwnBundle, ServedBundle string
}

func (e *Error) Error() string { return "jazz: " + e.Message }

// Unwrap is the sentinel of e's Kind, so errors.Is(err, ErrPermission)
// and the like hold.
func (e *Error) Unwrap() error {
	switch e.Kind {
	case KindClosed:
		return ErrClosed
	case KindPermission:
		return ErrPermission
	case KindNotSupported:
		return ErrNotSupported
	case KindConflict:
		return ErrConflict
	case KindOutcomeUnknown:
		return ErrOutcomeUnknown
	case KindIO:
		return ErrIO
	case KindNoAccount:
		return ErrNoAccount
	case KindUnsynced:
		return ErrUnsynced
	case KindReplaced:
		return ErrReplaced
	case KindNoUser:
		return ErrNoUser
	case KindBundleMismatch:
		return ErrBundleMismatch
	default:
		return ErrRefused
	}
}

// parseError reads jazz-ffi's error JSON ({"kind","message",…}), or
// plain text.
func parseError(text string) error {
	var e struct {
		Kind    string `json:"kind"`
		Message string `json:"message"`
		Code    string `json:"code"`
		Table   string `json:"table"`
		Column  string `json:"column"`
		UserID  string `json:"userId"`
		Pending int    `json:"pending"`
		Status  string `json:"status"`
		Own     string `json:"own"`
		Served  string `json:"served"`
	}
	if json.Unmarshal([]byte(text), &e) != nil || e.Message == "" {
		if strings.EqualFold(text, "closed") {
			return &Error{Kind: KindClosed, Message: "closed"}
		}
		e.Kind, e.Message = KindRefused, text
	}
	kind := normalizeKind(e.Kind, e.Message)
	return &Error{Kind: kind, Message: e.Message, Code: e.Code, Table: e.Table, Column: e.Column,
		UserID: e.UserID, Pending: e.Pending,
		SessionStatus: SessionPhase(e.Status), OwnBundle: e.Own, ServedBundle: e.Served}
}

// normalizeKind maps jazz-ffi's kinds onto Go's. jazz-ffi v1 reports
// "not supported yet" and permission refusals as "refused"; their
// messages tell them apart until it reports them as kinds of their own.
func normalizeKind(kind, message string) string {
	switch strings.ToLower(kind) {
	case "closed":
		return KindClosed
	case "io":
		return KindIO
	case "permission", "permissiondenied", "forbidden":
		return KindPermission
	case "notsupported", "unsupported":
		return KindNotSupported
	case "conflict":
		return KindConflict
	case "outcomeunknown":
		return KindOutcomeUnknown
	case "noaccount":
		return KindNoAccount
	case "unsynced":
		return KindUnsynced
	case "replaced":
		return KindReplaced
	case "nouser":
		return KindNoUser
	case "bundlemismatch":
		return KindBundleMismatch
	}
	lower := strings.ToLower(message)
	switch {
	case strings.Contains(lower, "not supported yet"):
		return KindNotSupported
	case strings.Contains(lower, "permission") || strings.Contains(lower, "not allowed") || strings.Contains(lower, "denied"):
		return KindPermission
	}
	return KindRefused
}
