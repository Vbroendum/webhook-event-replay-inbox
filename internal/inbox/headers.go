package inbox

import (
	"net/http"
	"strings"
)

// Headers that belong to a single connection, not to the message (RFC 9110,
// section 7.6.1, plus legacy names).
var hopByHop = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

// forwardHeaders returns a copy of h that is safe to send to the target.
// Everything not listed here, signature headers included, passes unchanged.
func forwardHeaders(h http.Header) http.Header {
	out := h.Clone()
	if out == nil {
		out = http.Header{}
	}
	// Connection may name further hop-by-hop headers, so read it first.
	for _, v := range h.Values("Connection") {
		for name := range strings.SplitSeq(v, ",") {
			out.Del(strings.TrimSpace(name))
		}
	}
	for _, name := range hopByHop {
		out.Del(name)
	}
	// Recomputed by net/http from the stored body, and already answered by us.
	out.Del("Content-Length")
	out.Del("Expect")
	// An empty value stops net/http from adding "Go-http-client/1.1".
	if _, ok := out["User-Agent"]; !ok {
		out.Set("User-Agent", "")
	}
	return out
}
