package main

import "testing"

func TestNormalizeValidateProxy(t *testing.T) {
	if got := normalizeProxy("us-hy2"); got != "socks5://127.0.0.1:10808" {
		t.Fatalf("us-hy2 -> %q", got)
	}
	if got := normalizeProxy("direct"); got != "" {
		t.Fatalf("direct -> %q", got)
	}
	for _, ok := range []string{"", "socks5://127.0.0.1:10808"} {
		if err := validateProxy(ok); err != nil {
			t.Fatalf("validate %q: %v", ok, err)
		}
	}
	for _, bad := range []string{"us-hy2", "jp-pool", "socks5://127.0.0.1", "http://127.0.0.1:8080"} {
		if err := validateProxy(bad); err == nil {
			t.Fatalf("validate %q 应报错", bad)
		}
	}
}
