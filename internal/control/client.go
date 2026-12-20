package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"time"
)

const maxResponseBytes = 4 << 20

var (
	// ErrNotSent marks a dial failure before any request could reach the daemon.
	ErrNotSent = errors.New("request not sent")

	errClientSocket = errors.New("--socket must be an absolute path")
	errResponse     = errors.New("invalid Quiesce response")
	errRequest      = errors.New("daemon request failed")
)

// Client sends requests exclusively to the selected Unix socket.
type Client struct {
	Socket string
}

func (c Client) Status(ctx context.Context) (Status, error) {
	var result Status
	if err := c.request(ctx, statusPath, "", &result); err != nil {
		return Status{}, err
	}

	if result.Phase == "" {
		return Status{}, fmt.Errorf("%w: missing phase", errResponse)
	}

	return result, nil
}

func (c Client) Plan(ctx context.Context, name string) (Preview, error) {
	var result Preview
	if err := c.request(ctx, planPrefix+url.PathEscape(name), "", &result); err != nil {
		return Preview{}, err
	}

	if len(result.Rows) == 0 {
		return Preview{}, fmt.Errorf("%w: missing plan rows", errResponse)
	}

	return result, nil
}

func (c Client) request(ctx context.Context, path, ticket string, out any) error {
	if !filepath.IsAbs(c.Socket) {
		return errClientSocket
	}

	method := http.MethodGet
	if ticket != "" {
		method = http.MethodPost
	}

	req, err := http.NewRequestWithContext(ctx, method, "http://quiesce"+path, nil)
	if err != nil {
		return fmt.Errorf("create Quiesce request: %w", err)
	}

	// Allow the daemon time to send its own timeout response.
	const grace = 5 * time.Second

	client := http.Client{
		Timeout: requestTimeout + grace,
		Transport: &http.Transport{
			DisableKeepAlives:  true,
			DisableCompression: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, "unix", c.Socket)
				if err != nil {
					return nil, fmt.Errorf("%w: %w", ErrNotSent, err)
				}

				return conn, nil
			},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	// A transition may span several per-target timeouts. Never retry a
	// POST automatically or apply the preview deadline to a live backup.
	if ticket != "" {
		client.Timeout = 0

		req.Header.Set(ticketHeader, ticket)

		if strings.HasPrefix(path, endPrefix) {
			req.Header.Set(warningHeader, "1")
		}
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("request via %q: %w", c.Socket, err)
	}

	return decodeReply(resp, out, ticket)
}

func decodeReply(resp *http.Response, out any, ticket string) error {
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err = errors.Join(err, resp.Body.Close()); err != nil {
		return fmt.Errorf("read Quiesce response: %w", err)
	}

	if len(body) > maxResponseBytes {
		return fmt.Errorf("%w: exceeds %d bytes", errResponse, maxResponseBytes)
	}

	contentType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		return fmt.Errorf("%w: HTTP %d, expected JSON", errResponse, resp.StatusCode)
	}

	if resp.StatusCode != http.StatusOK {
		var failure APIError
		if err := json.Unmarshal(body, &failure); err != nil || failure.Error == "" ||
			(ticket != "" && strings.Contains(failure.Error, ticket)) {
			return fmt.Errorf("%w: HTTP %d", errResponse, resp.StatusCode)
		}

		if resp.StatusCode == http.StatusConflict && failure.Error == ErrRejected.Error() {
			return fmt.Errorf("%w (HTTP %d)", ErrRejected, resp.StatusCode)
		}

		return fmt.Errorf("%w (HTTP %d): %s", errRequest, resp.StatusCode, failure.Error)
	}

	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%w: %w", errResponse, err)
	}

	return nil
}
