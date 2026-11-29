// Package appendwal persists etcd Raft Ready records through the s3-append API.
package appendwal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type client struct {
	base, token string
	http        *http.Client
}

func newClient(endpoint, token string, allowHTTP bool) (*client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Path != "" && u.Path != "/") || !(u.Scheme == "https" || allowHTTP && u.Scheme == "http") {
		return nil, errors.New("append endpoint must be an HTTPS origin or an explicitly enabled HTTP origin")
	}
	return &client{
		base: strings.TrimSuffix(u.String(), "/") + "/v1/objects/", token: token,
		http: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}, nil
}

func (c *client) request(ctx context.Context, method, key string, body []byte, headers http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+key, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	for k, values := range headers {
		req.Header[k] = values
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	return c.http.Do(req)
}

func retryDelay(ctx context.Context, attempt int) error {
	if attempt == 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After((50 * time.Millisecond) << (attempt - 1)):
		return nil
	}
}

func (c *client) read(ctx context.Context, method, key string) (*http.Response, error) {
	var last error
	for attempt := 0; attempt < 6; attempt++ {
		if err := retryDelay(ctx, attempt); err != nil {
			return nil, err
		}
		res, err := c.request(ctx, method, key, nil, nil)
		if err != nil {
			last = err
			continue
		}
		if res.StatusCode < 500 && res.StatusCode != 408 && res.StatusCode != 429 {
			return res, nil
		}
		last = fmt.Errorf("%s %s: %s", method, key, res.Status)
		res.Body.Close()
	}
	return nil, last
}

func (c *client) length(ctx context.Context, key string) (int64, error) {
	res, err := c.read(ctx, http.MethodHead, key)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return 0, nil
	}
	if res.StatusCode != http.StatusOK || res.ContentLength <= 0 {
		return 0, fmt.Errorf("HEAD %s: %s, length %d", key, res.Status, res.ContentLength)
	}
	return res.ContentLength, nil
}

// get reads one pinned object. The append API never creates empty objects.
func (c *client) get(ctx context.Context, key string, limit int64) ([]byte, error) {
	res, err := c.read(ctx, http.MethodGet, key)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if res.StatusCode != http.StatusOK || res.ContentLength <= 0 || res.ContentLength > limit {
		return nil, fmt.Errorf("GET %s: %s, length %d", key, res.Status, res.ContentLength)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, res.ContentLength+1))
	if err == nil && int64(len(data)) != res.ContentLength {
		err = io.ErrUnexpectedEOF
	}
	return data, err
}

func (c *client) append(ctx context.Context, key, id string, offset int64, generation uint64, data []byte) error {
	headers := http.Header{"Idempotency-Key": {id}, "Append-Offset": {strconv.FormatInt(offset, 10)}}
	var last error
	for attempt := 0; attempt < 6; attempt++ {
		if err := retryDelay(ctx, attempt); err != nil {
			return err
		}
		res, err := c.request(ctx, http.MethodPost, key, data, headers)
		if err != nil {
			last = err
			continue
		}
		body, err := io.ReadAll(io.LimitReader(res.Body, 8192))
		res.Body.Close()
		if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusCreated {
			last = fmt.Errorf("append %s at %d: %s", key, offset, res.Status)
			if res.StatusCode < 500 && res.StatusCode != 408 && res.StatusCode != 429 {
				return last
			}
			continue
		}
		var reply struct {
			Receipt struct {
				ID         string `json:"request_id"`
				Offset     int64  `json:"offset"`
				Length     int64  `json:"length"`
				Total      int64  `json:"total_length"`
				Generation uint64 `json:"generation"`
			} `json:"receipt"`
			Replayed bool `json:"replayed"`
		}
		if err == nil && json.Unmarshal(body, &reply) == nil && reply.Receipt.ID == id &&
			reply.Receipt.Offset == offset && reply.Receipt.Length == int64(len(data)) &&
			reply.Receipt.Total == offset+int64(len(data)) && reply.Receipt.Generation == generation &&
			reply.Replayed == (res.StatusCode == http.StatusOK) {
			return nil
		}
		last = fmt.Errorf("invalid append receipt for %s at %d", key, offset)
	}
	return last
}
