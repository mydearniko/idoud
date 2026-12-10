package cli

import (
	"net/http"
	"os"
	"strconv"
	"strings"
)

// rangeReceiptsEnv is the exact opt-in for per-range text receipts. Ordinary
// transfers emit none: the lines are a diagnostic stream, not progress.
const rangeReceiptsEnv = "IDOUD_RANGE_RECEIPTS"

// rangeReceiptsEnabled reports whether the opt-in value enables receipts.
// Only the literal "1" does; absent, empty, "0" and anything else stay off.
func rangeReceiptsEnabled(value string) bool {
	return strings.TrimSpace(value) == "1"
}

// rangeReceipt is one completed upload-chunk PUT or download-range GET
// attempt. The runner parses the emitted line, so field order, spelling and
// units are a stable contract: byte offsets address the source file with an
// exclusive end, and both timestamps are raw CLOCK_MONOTONIC nanoseconds.
type rangeReceipt struct {
	op       string
	host     string
	start    int64
	end      int64
	status   int
	bytes    int64
	cache    string
	pop      string
	tStartNS int64
	tEndNS   int64
	chunk    int64
	attempt  int
}

// emitRangeReceipt writes one receipt line to the CLI log stream (stderr,
// where "route probe ..." goes). The line is formatted first and handed to a
// single Write so concurrent range workers can never splice two receipts
// together. Colour styling is skipped on purpose: these lines are parsed.
func emitRangeReceipt(r rangeReceipt) {
	buf := make([]byte, 0, 192)
	buf = append(buf, "receipt op="...)
	buf = append(buf, r.op...)
	buf = append(buf, " host="...)
	buf = append(buf, receiptToken(r.host)...)
	buf = append(buf, " start="...)
	buf = strconv.AppendInt(buf, r.start, 10)
	buf = append(buf, " end="...)
	buf = strconv.AppendInt(buf, r.end, 10)
	buf = append(buf, " status="...)
	buf = strconv.AppendInt(buf, int64(r.status), 10)
	buf = append(buf, " bytes="...)
	buf = strconv.AppendInt(buf, r.bytes, 10)
	buf = append(buf, " cache="...)
	buf = append(buf, receiptToken(r.cache)...)
	buf = append(buf, " pop="...)
	buf = append(buf, receiptToken(r.pop)...)
	buf = append(buf, " t_start_ns="...)
	buf = strconv.AppendInt(buf, r.tStartNS, 10)
	buf = append(buf, " t_end_ns="...)
	buf = strconv.AppendInt(buf, r.tEndNS, 10)
	buf = append(buf, " chunk="...)
	buf = strconv.AppendInt(buf, r.chunk, 10)
	buf = append(buf, " attempt="...)
	buf = strconv.AppendInt(buf, int64(r.attempt), 10)
	buf = append(buf, '\n')
	_, _ = os.Stderr.Write(buf)
}

// receiptToken keeps a header-derived value inside one field; an absent value
// becomes the documented "-" placeholder.
func receiptToken(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "-"
	}
	return value
}

// receiptContentRange recovers the offsets the CLI encoded in its own
// Content-Range value ("bytes <start>-<end>/*") and returns them with an
// exclusive end.
func receiptContentRange(value string) (start, end int64) {
	span, found := strings.CutPrefix(strings.TrimSpace(value), "bytes ")
	if !found {
		return 0, 0
	}
	span, _, found = strings.Cut(span, "/")
	if !found {
		return 0, 0
	}
	first, last, found := strings.Cut(span, "-")
	if !found {
		return 0, 0
	}
	start, err := strconv.ParseInt(strings.TrimSpace(first), 10, 64)
	if err != nil {
		return 0, 0
	}
	lastOffset, err := strconv.ParseInt(strings.TrimSpace(last), 10, 64)
	if err != nil {
		return 0, 0
	}
	return start, lastOffset + 1
}

// receiptCacheStatus keeps only the documented public cache-status enum.
// Any other response value becomes the "-" placeholder, so an arbitrary or
// malformed header can never reach the receipt line.
func receiptCacheStatus(header http.Header) string {
	switch value := strings.ToUpper(strings.TrimSpace(header.Get("cf-cache-status"))); value {
	case "HIT", "MISS", "BYPASS", "DYNAMIC", "EXPIRED", "REVALIDATED", "STALE", "UPDATING":
		return value
	default:
		return ""
	}
}

// receiptPop keeps only a structurally valid PoP suffix of cf-ray
// ("<hex>-<POP>"): two to four uppercase ASCII letters. A malformed value
// yields the same "-" placeholder as a missing header.
func receiptPop(header http.Header) string {
	ray := strings.TrimSpace(header.Get("cf-ray"))
	i := strings.LastIndexByte(ray, '-')
	if i < 0 {
		return ""
	}
	suffix := ray[i+1:]
	if len(suffix) < 2 || len(suffix) > 4 {
		return ""
	}
	for _, r := range suffix {
		if r < 'A' || r > 'Z' {
			return ""
		}
	}
	return suffix
}
