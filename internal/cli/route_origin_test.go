package cli

import "testing"

func TestRouteOriginKeyBoundaries(t *testing.T) {
	for raw, want := range map[string]string{
		"https://edge-1.example/data?token=a":     "https://edge-1.example",
		"https://edge.example/bad%zz":             "https://edge.example/bad%zz",
		"https://edge.example/a\nb":               "https://edge.example/a\nb",
		"https://edge.example@other.example/data": "https://other.example",
		"https://EDGE.example:443/a":              "https://edge.example:443",
		"https://[::1]:8080/a":                    "https://[::1]:8080",
		"https:///file":                           "https:///file",
		"https://edge.example/a%20b":              "https://edge.example",
	} {
		if got := routeOriginKey(raw); got != want {
			t.Errorf("routeOriginKey(%q) = %q, want %q", raw, got, want)
		}
	}
}
