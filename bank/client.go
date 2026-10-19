package bank

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// ErrNotFound means the bank has no operation under the reference: it was
// never received, so sending it again cannot charge twice.
var ErrNotFound = errors.New("bank: no such operation")

// ErrConflict means the reference names a different operation.
var ErrConflict = errors.New("bank: reference already used for another operation")

// Client calls the bank. A call that times out or loses its connection
// returns an error that is none of the above: the bank may or may not have
// acted, and only a lookup tells.
type Client struct {
	base string
	http *http.Client
}

// NewClient returns a client that gives up on each call after timeout.
func NewClient(base string, timeout time.Duration) *Client {
	return &Client{base: base, http: &http.Client{Timeout: timeout}}
}

func (c *Client) Charge(ctx context.Context, req ChargeRequest) (Operation, error) {
	return c.do(ctx, http.MethodPost, "/charges", req)
}

func (c *Client) Refund(ctx context.Context, req RefundRequest) (Operation, error) {
	return c.do(ctx, http.MethodPost, "/refunds", req)
}

// Lookup asks for an operation by reference; kind is Charge or Refund.
func (c *Client) Lookup(ctx context.Context, kind, id string) (Operation, error) {
	return c.do(ctx, http.MethodGet, "/"+kind+"s/"+url.PathEscape(id), nil)
}

func (c *Client) do(ctx context.Context, method, path string, body any) (Operation, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return Operation{}, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return Operation{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return Operation{}, fmt.Errorf("bank: no answer: %w", err)
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
		var op Operation
		if err := json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&op); err != nil {
			return Operation{}, fmt.Errorf("bank: unreadable answer: %w", err)
		}
		return op, nil
	case http.StatusNotFound:
		return Operation{}, ErrNotFound
	case http.StatusConflict:
		return Operation{}, ErrConflict
	}
	return Operation{}, fmt.Errorf("bank: %s %s: status %d", method, path, res.StatusCode)
}
