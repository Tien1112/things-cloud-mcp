package thingscloud

import (
	"fmt"
	"regexp"
)

const maxDebugLogBytes = 16 * 1024

func formatDebugLogBody(bs []byte) string {
	if len(bs) <= maxDebugLogBytes {
		return string(bs)
	}
	return fmt.Sprintf("%s\n...[truncated %d bytes]", string(bs[:maxDebugLogBytes]), len(bs)-maxDebugLogBytes)
}

var authorizationHeader = regexp.MustCompile(`(?im)^(Authorization:)[^\r\n]*`)

// redactAuthorization hides credentials in a dumped HTTP request.
func redactAuthorization(bs []byte) []byte {
	return authorizationHeader.ReplaceAll(bs, []byte("$1 [redacted]"))
}
