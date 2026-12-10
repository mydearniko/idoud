package cli

import (
	"net"
	"strings"
	"sync"
)

type chunkOriginIPSet struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

func (s *chunkOriginIPSet) add(ip string) (added bool, count int) {
	if s == nil {
		return false, 0
	}
	ip = strings.TrimSpace(ip)
	if ip == "" {
		return false, 0
	}
	s.mu.Lock()
	if s.seen == nil {
		s.seen = make(map[string]struct{})
	}
	if _, exists := s.seen[ip]; exists {
		count = len(s.seen)
		s.mu.Unlock()
		return false, count
	}
	s.seen[ip] = struct{}{}
	count = len(s.seen)
	s.mu.Unlock()
	return true, count
}

func (s *chunkOriginIPSet) count() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	count := len(s.seen)
	s.mu.Unlock()
	return count
}

func normalizeRemoteIP(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	host := strings.TrimSpace(addr.String())
	if host == "" {
		return ""
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimPrefix(host, "[")
	host = strings.TrimSuffix(host, "]")
	ip := net.ParseIP(host)
	if ip == nil {
		return ""
	}
	return ip.String()
}

func (u *uploader) recordChunkRemoteIP(addr net.Addr) {
	if u == nil || u.chunkIPs == nil {
		return
	}
	ip := normalizeRemoteIP(addr)
	if ip == "" {
		return
	}
	added, count := u.chunkIPs.add(ip)
	if !added {
		return
	}
	// Count distinct origins only: resolved addresses are infrastructure detail
	// and never belong on a terminal or in a log stream.
	u.logf("chunk_origin_ips count=%d ips=-", count)
}

func (u *uploader) logChunkOriginIPs() {
	if u == nil {
		return
	}
	u.logf("chunk_origin_ips count=%d ips=-", u.chunkIPs.count())
}
