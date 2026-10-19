package web

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

func get(t *testing.T, h http.Handler, path string) (*http.Response, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
	b, _ := io.ReadAll(rec.Result().Body)
	return rec.Result(), string(b)
}

func TestPage(t *testing.T) {
	h := New(slog.New(slog.DiscardHandler), Options{Notice: "Play money only.", Funds: 1_000_000, MerchantFunds: 100_000,
		MaxPayments: 50, TTL: time.Hour, Faults: true, SiteURL: "https://lab.example"})
	res, page := get(t, h, "/")
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Security-Policy") != CSP {
		t.Fatalf("page: %d, CSP %q", res.StatusCode, res.Header.Get("Content-Security-Policy"))
	}
	for _, want := range []string{"Play money only.", "10,000.00 credits", "1,000.00", "up to 50 payments", "for 60 minutes",
		`data-scenario="bank_timeout"`, `data-faults="true"`, `href="https://lab.example/projects/settle"`} {
		if !strings.Contains(page, want) {
			t.Errorf("page lacks %q", want)
		}
	}
	// No card fields, no inline script or style, nothing from elsewhere.
	for _, bad := range []*regexp.Regexp{
		regexp.MustCompile(`(?i)<input[^>]*(card|cvc|cvv|expir|pan\b)`),
		regexp.MustCompile(`<script>`), regexp.MustCompile(`(?i)\sstyle=`), regexp.MustCompile(`(?i)\son[a-z]+=`),
		regexp.MustCompile(`(src|href)="(https?:)?//[^"]*"[^>]*>\s*</script>`),
	} {
		if m := bad.FindString(page); m != "" {
			t.Errorf("page has %q", m)
		}
	}
	for _, m := range regexp.MustCompile(`(?:src|href)="(/static/[^"]+)"`).FindAllStringSubmatch(page, -1) {
		res, body := get(t, h, m[1])
		if res.StatusCode != http.StatusOK || body == "" || !strings.Contains(m[1], "?v=") ||
			!strings.Contains(res.Header.Get("Cache-Control"), "max-age=31536000") {
			t.Errorf("%s: %d, cache %q", m[1], res.StatusCode, res.Header.Get("Cache-Control"))
		}
	}
	if res, _ := get(t, h, "/nope"); res.StatusCode != http.StatusNotFound {
		t.Errorf("/nope: %d", res.StatusCode)
	}

	h = New(slog.New(slog.DiscardHandler), Options{Notice: "x", TTL: time.Hour})
	if _, page := get(t, h, "/"); !strings.Contains(page, `data-faults="false"`) || !strings.Contains(page, `data-fault="leader" disabled`) {
		t.Error("the leader kill is offered without supervisors")
	}
}

func TestFormatCredits(t *testing.T) {
	for minor, want := range map[int64]string{0: "0.00", 5: "0.05", 100: "1.00", 123456: "1,234.56", 100000000: "1,000,000.00", -250: "-2.50"} {
		if got := formatCredits(minor); got != want {
			t.Errorf("formatCredits(%d) = %q, want %q", minor, got, want)
		}
	}
}
