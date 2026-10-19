package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Easlkad/settle/payment"
)

type createRequest struct {
	Amount      int64
	Scenario    payment.Scenario
	Description *string
	Confirm     bool
}

// parseObject decodes a JSON object into its fields, refusing fields not
// in allowed. An empty body is an empty object.
func parseObject(body []byte, allowed ...string) (map[string]json.RawMessage, *Error) {
	fields := map[string]json.RawMessage{}
	if len(bytes.TrimSpace(body)) == 0 {
		return fields, nil
	}
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return nil, newError(400, typeInvalidRequest, "invalid_json", "the body must be a JSON object")
	}
	for name := range fields {
		if !slices.Contains(allowed, name) {
			return nil, paramError("unknown_field", name, fmt.Sprintf("unknown field; allowed fields: %s", strings.Join(allowed, ", ")))
		}
	}
	return fields, nil
}

func isNull(raw json.RawMessage) bool { return raw == nil || string(raw) == "null" }

func parseCreate(body []byte) (createRequest, *Error) {
	req := createRequest{Scenario: payment.ScenarioOK}
	fields, e := parseObject(body, "amount", "scenario", "description", "confirm")
	if e != nil {
		return req, e
	}
	raw, ok := fields["amount"]
	if !ok || isNull(raw) {
		return req, paramError("missing_param", "amount", "amount is required, in minor units (100 = 1 credit)")
	}
	amountErr := paramError("invalid_param", "amount",
		fmt.Sprintf("amount must be a whole number of minor units from %d to %d", payment.MinAmount, payment.MaxAmount))
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || n < payment.MinAmount || n > payment.MaxAmount {
		return req, amountErr
	}
	req.Amount = n

	if raw := fields["scenario"]; !isNull(raw) {
		var s string
		if json.Unmarshal(raw, &s) != nil || !payment.Scenario(s).Valid() {
			names := make([]string, len(payment.Scenarios))
			for i, s := range payment.Scenarios {
				names[i] = string(s)
			}
			return req, paramError("invalid_param", "scenario", "scenario must be one of: "+strings.Join(names, ", "))
		}
		req.Scenario = payment.Scenario(s)
	}
	if raw := fields["description"]; !isNull(raw) {
		var s string
		if json.Unmarshal(raw, &s) != nil || utf8.RuneCountInString(s) > payment.MaxDescribe || strings.IndexFunc(s, unicode.IsControl) >= 0 {
			return req, paramError("invalid_param", "description",
				fmt.Sprintf("description must be text of at most %d characters, without control characters", payment.MaxDescribe))
		}
		req.Description = &s
	}
	if raw := fields["confirm"]; !isNull(raw) {
		if json.Unmarshal(raw, &req.Confirm) != nil {
			return req, paramError("invalid_param", "confirm", "confirm must be true or false")
		}
	}
	return req, nil
}

// validIdempotencyKey allows 1 to 255 printable ASCII characters without
// spaces.
func validIdempotencyKey(key string) bool {
	if len(key) == 0 || len(key) > 255 {
		return false
	}
	for i := range len(key) {
		if key[i] < 0x21 || key[i] > 0x7e {
			return false
		}
	}
	return true
}

// cardFieldNames are field names that only card data would use; names are
// compared lowercased, without '_' and '-'.
var cardFieldNames = []string{"pan", "cvc", "cvv", "cvv2", "cvc2", "number", "expmonth", "expyear", "expiry", "expiration", "expdate"}

// hasCardData reports whether a body looks like it carries card data: a
// run of 13 to 19 digits, spaces or dashes allowed between them, that
// passes the Luhn check, or a field named like a card's. Such a request is
// refused before anything reads, stores or logs it.
func hasCardData(body []byte) bool {
	digits := make([]byte, 0, 19)
	flush := func() bool {
		ok := len(digits) >= 13 && len(digits) <= 19 && luhn(digits)
		digits = digits[:0]
		return ok
	}
	for i, c := range body {
		switch {
		case '0' <= c && c <= '9':
			if len(digits) < 20 {
				digits = append(digits, c)
			}
		case (c == ' ' || c == '-') && len(digits) > 0 && i+1 < len(body) && '0' <= body[i+1] && body[i+1] <= '9':
		default:
			if flush() {
				return true
			}
		}
	}
	if flush() {
		return true
	}
	var v any
	if json.Unmarshal(body, &v) != nil {
		return false
	}
	return hasCardField(v)
}

func hasCardField(v any) bool {
	switch v := v.(type) {
	case map[string]any:
		for name, field := range v {
			norm := strings.NewReplacer("_", "", "-", "").Replace(strings.ToLower(name))
			if strings.Contains(norm, "card") || slices.Contains(cardFieldNames, norm) || hasCardField(field) {
				return true
			}
		}
	case []any:
		for _, item := range v {
			if hasCardField(item) {
				return true
			}
		}
	}
	return false
}

func luhn(digits []byte) bool {
	sum := 0
	for i := range digits {
		d := int(digits[len(digits)-1-i] - '0')
		if i%2 == 1 {
			if d *= 2; d > 9 {
				d -= 9
			}
		}
		sum += d
	}
	return sum%10 == 0
}

// parseReference reads a platform's session request: its reference, 1 to
// 64 letters, digits and _.:- (the sale it is for, say).
func parseReference(body []byte) (string, *Error) {
	fields, e := parseObject(body, "reference")
	if e != nil {
		return "", e
	}
	var ref string
	if raw := fields["reference"]; isNull(raw) {
		return "", paramError("missing_param", "reference", "reference is required: what this session is for, such as a sale")
	} else if json.Unmarshal(raw, &ref) != nil || ref == "" || len(ref) > 64 || strings.IndexFunc(ref, func(r rune) bool {
		return !('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || strings.ContainsRune("_.:-", r))
	}) >= 0 {
		return "", paramError("invalid_param", "reference", "reference must be 1 to 64 letters, digits and _.:-")
	}
	return ref, nil
}
