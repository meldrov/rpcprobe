package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
)

// Kind is a coarse classification of a call outcome used by probes.
type Kind int

const (
	// OK means the call succeeded.
	OK Kind = iota
	// Unsupported means the server reported the method as unknown/disabled.
	Unsupported
	// RateLimited means the server throttled the request.
	RateLimited
	// Timeout means the call did not complete within the deadline.
	Timeout
	// Failed is any other error (transport, HTTP 5xx, unexpected RPC error).
	Failed
	// Skipped means the probe was not run (e.g. --quick).
	Skipped
)

func (k Kind) String() string {
	switch k {
	case OK:
		return "ok"
	case Unsupported:
		return "unsupported"
	case RateLimited:
		return "rate-limited"
	case Timeout:
		return "timeout"
	case Skipped:
		return "skipped"
	default:
		return "error"
	}
}

// MarshalText lets Kind serialise as a string in JSON.
func (k Kind) MarshalText() ([]byte, error) { return []byte(k.String()), nil }

// UnmarshalText parses the string form produced by MarshalText.
func (k *Kind) UnmarshalText(b []byte) error {
	switch string(b) {
	case "ok":
		*k = OK
	case "unsupported":
		*k = Unsupported
	case "rate-limited":
		*k = RateLimited
	case "timeout":
		*k = Timeout
	case "error":
		*k = Failed
	case "skipped":
		*k = Skipped
	default:
		return fmt.Errorf("unknown kind %q", b)
	}
	return nil
}

// Classify maps an error returned by Client into a Kind.
func Classify(err error) Kind {
	if err == nil {
		return OK
	}
	if IsRateLimited(err) {
		return RateLimited
	}
	if IsMethodNotFound(err) {
		return Unsupported
	}
	if IsTimeout(err) {
		return Timeout
	}
	return Failed
}

// IsMethodNotFound reports whether err means the method is not available.
func IsMethodNotFound(err error) bool {
	var re *Error
	if errors.As(err, &re) {
		if re.Code == -32601 {
			return true
		}
		m := strings.ToLower(re.Message)
		for _, s := range []string{
			"method not found",
			"method not supported",
			"not supported",
			"unsupported method",
			"does not exist",
			"is not available",
			"not available",
			"not allowed",
			"not whitelisted",
			"method disabled",
			"is disabled",
			"unknown method",
			"not implemented",
			"unsupported rpc",
			"not enabled",
		} {
			if strings.Contains(m, s) {
				return true
			}
		}
		// Some gateways answer -32600/-32602 for disabled namespaces; treat
		// "invalid request" mentioning the method name as unsupported only
		// through the message heuristics above.
	}
	var he *HTTPError
	if errors.As(err, &he) {
		switch he.StatusCode {
		case 404, 405, 501:
			// The route/method is not served.
			return true
		case 401, 403:
			// Forbidden for this key/plan: not usable, and not a rate limit
			// (IsRateLimited runs first in Classify and catches those).
			return !IsRateLimited(err)
		}
	}
	return false
}

// IsMethodMissing is the strict variant of IsMethodNotFound: it only returns
// true for an explicit -32601 / "method not found" answer or an HTTP 404/405/501,
// not for plan/permission errors. Probes that try several parameter shapes use
// it to decide whether retrying with different parameters makes sense.
func IsMethodMissing(err error) bool {
	var re *Error
	if errors.As(err, &re) {
		if re.Code == -32601 {
			return true
		}
		m := strings.ToLower(re.Message)
		return strings.Contains(m, "method not found") || strings.Contains(m, "does not exist") || strings.Contains(m, "unknown method")
	}
	var he *HTTPError
	if errors.As(err, &he) {
		return he.StatusCode == 404 || he.StatusCode == 405 || he.StatusCode == 501
	}
	return false
}

// IsRateLimited reports whether err looks like throttling.
func IsRateLimited(err error) bool {
	var he *HTTPError
	if errors.As(err, &he) {
		if he.StatusCode == 429 {
			return true
		}
		b := strings.ToLower(he.Body)
		if he.StatusCode == 403 || he.StatusCode == 503 || he.StatusCode == 402 || he.StatusCode == 500 {
			if strings.Contains(b, "rate limit") || strings.Contains(b, "ratelimit") ||
				strings.Contains(b, "too many") || strings.Contains(b, "quota") ||
				strings.Contains(b, "usage limit") || strings.Contains(b, "throttl") {
				return true
			}
		}
		if he.RPC != nil {
			return IsRateLimited(he.RPC)
		}
		return false
	}
	var re *Error
	if errors.As(err, &re) {
		switch re.Code {
		case -32005, -32016, -32029, -32090, -33000, 429:
			// -32005 (Infura/Alchemy limit), -32016 (Alchemy/others), -32029 (QuickNode),
			// -33000/-32090 seen on various gateways.
			m := strings.ToLower(re.Message)
			if re.Code == -32005 && !(strings.Contains(m, "rate") || strings.Contains(m, "too many") ||
				strings.Contains(m, "capacity") || strings.Contains(m, "throttl") || strings.Contains(m, "quota") ||
				strings.Contains(m, "request") || strings.Contains(m, "usage")) {
				// -32005 is also used for "limit exceeded" / "query returned more than
				// N results" (getLogs) on geth-style nodes; only treat it as rate
				// limiting when the message talks about requests/rate.
				return false
			}
			return true
		}
		m := strings.ToLower(re.Message)
		for _, s := range []string{
			"rate limit",
			"ratelimit",
			"rate-limit",
			"too many requests",
			"request limit",
			"requests per second",
			"throttl",
			"quota",
			"capacity",
			"daily request count exceeded",
			"usage limit",
			"too many concurrent",
			"compute units",
			"cu/s",
			"slow down",
		} {
			if strings.Contains(m, s) {
				return true
			}
		}
	}
	return false
}

// IsTimeout reports whether err is a deadline/timeout error.
func IsTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "timeout") || strings.Contains(s, "deadline exceeded")
}
