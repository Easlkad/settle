package api

import (
	"strings"
	"testing"

	"github.com/Easlkad/settle/payment"
)

func TestCardData(t *testing.T) {
	for body, want := range map[string]bool{
		`{"description":"4242 4242 4242 4242"}`: true,
		`{"description":"4242-4242-4242-4242"}`: true,
		`{"amount":4242424242424242}`:           true,
		`{"x":"378282246310005"}`:               true, // 15 digits
		`{"description":"4242424242424241"}`:    false,
		`{"description":"call 555 0100"}`:       false,
		`{"amount":100000000}`:                  false,
		`{"cardNumber":"x"}`:                    true,
		`{"Card-Holder":"x"}`:                   true,
		`{"a":[{"exp_month":1}]}`:               true,
		`{"company":"acme","span":1}`:           false,
		`not json 4242424242424242`:             true,
	} {
		if got := hasCardData([]byte(body)); got != want {
			t.Errorf("hasCardData(%s) = %v", body, got)
		}
	}
}

// Whatever the body, parsing never panics and accepts only what the API
// allows; a body carrying card data is caught before it.
func FuzzParseCreate(f *testing.F) {
	for _, s := range []string{`{"amount":1500}`, `{"amount":1,"scenario":"bank_slow","confirm":true,"description":"x"}`,
		`{"amount":1.5}`, `[]`, ``, `null`, `{"amount":100000000,"description":"4242 4242 4242 4242"}`, `{"amount":"1"}`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, body string) {
		if hasCardData([]byte(body)) {
			return
		}
		req, e := parseCreate([]byte(body))
		if e != nil {
			if e.Status != 400 || e.Code == "" || e.Message == "" {
				t.Fatalf("bad error %+v", e)
			}
			return
		}
		if req.Amount < payment.MinAmount || req.Amount > payment.MaxAmount || !req.Scenario.Valid() {
			t.Fatalf("accepted %+v from %q", req, body)
		}
		if d := req.Description; d != nil && (len([]rune(*d)) > payment.MaxDescribe || strings.ContainsAny(*d, "\x00\n\r\t")) {
			t.Fatalf("accepted description %q", *d)
		}
	})
}

func FuzzIdempotencyKey(f *testing.F) {
	f.Add("abc")
	f.Add("with space")
	f.Fuzz(func(t *testing.T, key string) {
		if validIdempotencyKey(key) && (len(key) > 255 || strings.ContainsAny(key, " \t\r\n\x00") || strings.ContainsFunc(key, func(r rune) bool { return r > 0x7e })) {
			t.Fatalf("accepted %q", key)
		}
	})
}
