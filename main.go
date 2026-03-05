package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/cenkalti/backoff/v4"
)

var logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

// RetryDecision is the outcome returned by a RetryPolicy after each attempt.
type RetryDecision int

const (
	// RetryDecisionSucceed — attempt succeeded; return the response to the caller.
	RetryDecisionSucceed RetryDecision = iota
	// RetryDecisionRetry — transient error; drain the body and retry after backoff.
	RetryDecisionRetry
	// RetryDecisionAbort — permanent error; stop immediately and return the error.
	RetryDecisionAbort
)

// RetryPolicy classifies each HTTP attempt and tells the transport what to do next.
// resp is nil when err is non-nil (standard http.RoundTripper contract).
type RetryPolicy func(resp *http.Response, err error) RetryDecision

// BackoffProvider creates a fresh backoff.BackOff for each request,
// so that counters and timers are isolated between independent calls.
type BackoffProvider func() backoff.BackOff

// RetryRoundTripper wraps any http.RoundTripper with transparent retry logic.
// The http.Client using this transport is completely unaware of retries:
// client.Do behaves like a normal single call while retries happen inside.
//
// To compose behaviours, chain RoundTrippers:
//
//	&RetryRoundTripper{Base: &AuthRoundTripper{Base: http.DefaultTransport}, ...}
type RetryRoundTripper struct {
	// Base is the underlying transport. Falls back to http.DefaultTransport when nil.
	Base http.RoundTripper

	// Policy classifies each attempt: succeed, retry, or abort.
	Policy RetryPolicy

	// NewBackoff is called once per request to obtain an isolated BackOff instance.
	NewBackoff BackoffProvider
}

// RoundTrip implements http.RoundTripper.
func (rt *RetryRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	base := rt.Base
	if base == nil {
		base = http.DefaultTransport
	}

	bo := backoff.WithContext(rt.NewBackoff(), req.Context())

	var (
		resp    *http.Response
		attempt int
	)

	err := backoff.Retry(func() error {
		attempt++

		// Clone preserves headers and context across attempts.
		// Body is re-created via GetBody when available; callers must set GetBody
		// for requests with non-nil bodies (http.NewRequest does this automatically
		// for bytes.Buffer / strings.Reader / bytes.Reader sources).
		r := req.Clone(req.Context())
		if req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return backoff.Permanent(fmt.Errorf("re-create request body: %w", err))
			}
			r.Body = body
		}

		var doErr error
		resp, doErr = base.RoundTrip(r)

		switch rt.Policy(resp, doErr) {

		case RetryDecisionSucceed:
			logger.Info("request succeeded",
				"attempt", attempt,
				"status", resp.StatusCode,
				"url", req.URL.String(),
			)
			return nil

		case RetryDecisionRetry:
			// Drain and close the body to allow the underlying connection to be reused.
			if resp != nil {
				preview, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
				resp.Body.Close()
				resp = nil
				logger.Warn("transient server error, will retry",
					"attempt", attempt,
					"url", req.URL.String(),
					"body_preview", string(preview),
				)
				return fmt.Errorf("server error on attempt %d", attempt)
			}
			// resp == nil means doErr != nil and the policy still chose Retry.
			logger.Warn("transient error, will retry",
				"attempt", attempt,
				"url", req.URL.String(),
				"error", doErr,
			)
			return doErr

		default: // RetryDecisionAbort
			if doErr != nil {
				logger.Error("permanent transport error, stopping",
					"attempt", attempt,
					"url", req.URL.String(),
					"error", doErr,
				)
				return backoff.Permanent(doErr)
			}
			// HTTP-level permanent failure: capture status before closing body.
			status := resp.StatusCode
			preview, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			resp.Body.Close()
			resp = nil
			logger.Error("permanent HTTP error, stopping",
				"attempt", attempt,
				"status", status,
				"url", req.URL.String(),
				"body_preview", string(preview),
			)
			return backoff.Permanent(fmt.Errorf("HTTP %d", status))
		}
	}, bo)

	if err != nil {
		// Unwrap backoff.Permanent so callers see the original error.
		var perm *backoff.PermanentError
		if errors.As(err, &perm) {
			return nil, perm.Err
		}
		return nil, err
	}

	return resp, nil
}

// DefaultRetryPolicy implements a standard retry heuristic:
//   - transport / network errors → abort (not retried; reconnection is the caller's concern)
//   - 5xx responses              → retry (transient server errors)
//   - 4xx responses              → abort (client-side errors, retrying won't help)
//   - 2xx / 3xx responses        → success
func DefaultRetryPolicy(resp *http.Response, err error) RetryDecision {
	if err != nil {
		return RetryDecisionAbort
	}
	switch {
	case resp.StatusCode >= 500:
		return RetryDecisionRetry
	case resp.StatusCode >= 400:
		return RetryDecisionAbort
	default:
		return RetryDecisionSucceed
	}
}

// NewDefaultBackoff returns an exponential backoff suitable for typical API calls:
// starts at 500 ms, doubles on each attempt up to 30 s, gives up after 2 min total.
func NewDefaultBackoff() backoff.BackOff {
	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = 500 * time.Millisecond
	bo.Multiplier = 2
	bo.MaxInterval = 30 * time.Second
	bo.MaxElapsedTime = 2 * time.Minute
	return bo
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// The client has no knowledge of retry logic — it simply calls Do as usual.
	// Retries are handled transparently by RetryRoundTripper at the transport layer.
	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &RetryRoundTripper{
			Base:       http.DefaultTransport,
			Policy:     DefaultRetryPolicy,
			NewBackoff: NewDefaultBackoff,
		},
	}

	urls := []string{
		"https://httpbin.org/status/500", // triggers retries
		"https://httpbin.org/status/404", // permanent stop
		"https://httpbin.org/get",        // success
	}

	for _, u := range urls {
		fmt.Printf("\n=== GET %s ===\n", u)

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			logger.Error("failed to build request", "url", u, "error", err)
			continue
		}

		resp, err := client.Do(req)
		if err != nil {
			logger.Error("request ultimately failed", "url", u, "error", err)
			continue
		}

		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		resp.Body.Close()
		fmt.Printf("final status: %d, body: %s\n", resp.StatusCode, body)
	}
}
