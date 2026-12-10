package cli

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"syscall"
	"unicode"
)

// publicTransportError is the public form of a failed HTTP round trip. It
// keeps the operation and a coarse, stable cause category so timeouts, DNS,
// refused connections and TLS failures stay diagnosable, but it never prints
// the request URL (userinfo, query, fragment), resolved addresses or the
// nested transport error text. The original error stays reachable through
// Unwrap, so errors.Is/As classification keeps working.
type publicTransportError struct {
	op    string
	kind  string
	cause error
}

func (e *publicTransportError) Error() string {
	if e == nil {
		return "request failed"
	}
	op := strings.TrimSpace(e.op)
	if op == "" {
		op = "request"
	}
	if e.kind == "" {
		return op + " failed"
	}
	return op + " failed: " + e.kind
}

func (e *publicTransportError) Unwrap() error { return e.cause }

// redactTransportError converts a client.Do error into its public category
// form. Call it only at the untrusted network boundary; the wrapped cause is
// retained for retry and cancellation classification.
func redactTransportError(op string, err error) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr != nil && urlErr.Err != nil {
		err = urlErr.Err
	}
	return &publicTransportError{op: op, kind: transportErrorKind(err), cause: err}
}

func transportErrorKind(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		if dnsErr.IsNotFound {
			return "host not found"
		}
		return "dns lookup failed"
	}
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return "tls certificate verification failed"
	}
	var recordErr tls.RecordHeaderError
	if errors.As(err, &recordErr) {
		return "tls handshake failed"
	}
	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection reset"
	case errors.Is(err, syscall.ENETUNREACH), errors.Is(err, syscall.EHOSTUNREACH):
		return "network unreachable"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "connection closed early"
	}
	return "network error"
}

// publicRunError returns the text a machine-readable run record may store for
// err. Terminal-facing code already receives errors sanitized at their source;
// this additionally drops local absolute paths and request URLs from errors
// that reach the opt-in wall record directly.
func publicRunError(err error) string {
	if err == nil {
		return ""
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return (&publicTransportError{op: "request", kind: transportErrorKind(err), cause: err}).Error()
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Op + ": " + publicCauseText(pathErr.Err)
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		return linkErr.Op + ": " + publicCauseText(linkErr.Err)
	}
	return err.Error()
}

func publicCauseText(err error) string {
	if err == nil {
		return "failed"
	}
	if text := transportErrorKind(err); text != "" && text != "network error" {
		return text
	}
	return "failed"
}

// publicResultURL returns raw only when it is a safe result link. Ordinary
// uploads accept absolute http(s) links; speedtest runs additionally accept
// the documented speedtest:// result. Any other successful-response text
// yields "" so a benign acknowledgement is ignored instead of printed.
func publicResultURL(raw string, speedtest bool) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if speedtest && strings.HasPrefix(trimmed, "speedtest://") {
		if strings.ContainsFunc(trimmed, unicode.IsControl) || strings.ContainsFunc(trimmed, unicode.IsSpace) {
			return ""
		}
		if parsed, err := url.Parse(trimmed); err == nil && parsed != nil && parsed.Scheme == "speedtest" {
			return trimmed
		}
		return ""
	}
	validated, err := validatePublicURL(trimmed)
	if err != nil {
		return ""
	}
	return validated
}

// validatePublicURL accepts only absolute http(s) URLs without userinfo,
// control characters or whitespace. It is used where a server-supplied value
// is about to be printed as the public result link.
func validatePublicURL(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.ContainsFunc(raw, unicode.IsControl) || strings.ContainsFunc(raw, unicode.IsSpace) {
		return "", errors.New("invalid public URL")
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed == nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil {
		return "", errors.New("invalid public URL")
	}
	return parsed.String(), nil
}

func transportErrorf(op string, err error) error {
	return fmt.Errorf("%s: %w", op, redactTransportError(op, err))
}
