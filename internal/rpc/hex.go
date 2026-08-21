package rpc

import (
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// ParseUint64 parses a 0x-prefixed hex quantity into a uint64.
func ParseUint64(s string) (uint64, error) {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "0x") && !strings.HasPrefix(s, "0X") {
		// Some nodes return decimal strings for net_version; accept them.
		return strconv.ParseUint(s, 10, 64)
	}
	h := s[2:]
	if h == "" {
		return 0, fmt.Errorf("empty hex quantity %q", s)
	}
	return strconv.ParseUint(h, 16, 64)
}

// ParseBig parses a 0x-prefixed hex quantity into a big.Int.
func ParseBig(s string) (*big.Int, error) {
	s = strings.TrimSpace(s)
	base := 10
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		s = s[2:]
		base = 16
	}
	if s == "" {
		return nil, fmt.Errorf("empty quantity")
	}
	n, ok := new(big.Int).SetString(s, base)
	if !ok {
		return nil, fmt.Errorf("invalid quantity %q", s)
	}
	return n, nil
}

// Hex formats a uint64 as a 0x-prefixed hex quantity.
func Hex(n uint64) string { return "0x" + strconv.FormatUint(n, 16) }
