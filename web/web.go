// Package web is settle's sandbox panel: one page whose script is a client
// of the public API under /v1/, like any other. Every request it makes is
// shown with its curl equivalent, so the panel never does what the API
// cannot.
package web

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Easlkad/settle/payment"
)

//go:embed templates/index.html
var templateFS embed.FS

//go:embed static
var staticFS embed.FS

// Options are what the page says about the sandbox.
type Options struct {
	// Notice is shown at the top of the page and in its footer.
	Notice string
	// Funds and MerchantFunds are what a session starts with, in minor
	// units; MaxPayments how many payments it may make; TTL how long it
	// lasts.
	Funds, MerchantFunds int64
	MaxPayments          int
	TTL                  time.Duration
	// Faults tells whether the ledger leader can be killed.
	Faults bool
	// SiteURL, when set, is linked from the page (the showcase site).
	SiteURL string
}

type page struct {
	Options
	Scenarios  []payment.Scenario
	FeePercent int
	Unit       string
}

// New returns the panel's handler: the page at / and its files under
// /static/. Every response carries a strict Content-Security-Policy; the
// script talks to the same origin only.
func New(logger *slog.Logger, o Options) http.Handler {
	static, _ := fs.Sub(staticFS, "static")
	funcs := template.FuncMap{
		"asset":   assetVersions(static),
		"credits": func(minor int64) string { return formatCredits(minor) },
		"minutes": func(d time.Duration) int { return int(d.Minutes()) },
	}
	tmpl := template.Must(template.New("").Funcs(funcs).ParseFS(templateFS, "templates/index.html"))
	data := page{Options: o, Scenarios: payment.Scenarios, FeePercent: payment.FeePercent, Unit: payment.Unit}

	mux := http.NewServeMux()
	mux.Handle("GET /static/", http.StripPrefix("/static/", cacheFor(365*24*time.Hour, http.FileServerFS(static))))
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		if err := tmpl.ExecuteTemplate(&buf, "index.html", data); err != nil {
			logger.Error("panel", "err", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		buf.WriteTo(w)
	})
	return secure(mux)
}

// formatCredits writes minor units as credits with two decimals and
// thousands separators: 1000000 is 10,000.00.
func formatCredits(minor int64) string {
	sign := ""
	if minor < 0 {
		sign, minor = "-", -minor
	}
	whole := strconv.FormatInt(minor/payment.MinorUnits, 10)
	for i := len(whole) - 3; i > 0; i -= 3 {
		whole = whole[:i] + "," + whole[i:]
	}
	cents := strconv.FormatInt(minor%payment.MinorUnits+payment.MinorUnits, 10)[1:]
	return sign + whole + "." + cents
}

// assetVersions returns the asset template function: a static file's path
// with a content hash, so a changed file is never served from a stale cache.
func assetVersions(static fs.FS) func(string) string {
	versions := map[string]string{}
	_ = fs.WalkDir(static, ".", func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if b, err := fs.ReadFile(static, path); err == nil {
				sum := sha256.Sum256(b)
				versions[path] = hex.EncodeToString(sum[:4])
			}
		}
		return nil
	})
	return func(name string) string { return "/static/" + name + "?v=" + versions[name] }
}

// CSP is the panel's Content-Security-Policy: nothing but its own files,
// and requests to its own origin.
const CSP = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; " +
	"frame-ancestors 'none'; base-uri 'none'; form-action 'none'"

func secure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", CSP)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func cacheFor(d time.Duration, next http.Handler) http.Handler {
	value := "public, max-age=" + strconv.Itoa(int(d.Seconds()))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", value)
		next.ServeHTTP(w, r)
	})
}
