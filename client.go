// Package aria2g provides a client for aria2's JSON-RPC API over HTTP and WebSocket.
package aria2g

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	// DefaultEndpoint is the aria2 JSON-RPC endpoint used when Config.Endpoint
	// is empty.
	DefaultEndpoint = "http://localhost:6800/jsonrpc"
	// DefaultMaxResponseBytes is the default maximum size of one RPC response.
	DefaultMaxResponseBytes = int64(16 << 20)
	// DefaultNotificationBuffer is the default number of WebSocket
	// notifications that may wait for the application.
	DefaultNotificationBuffer = 64
)

var (
	// ErrResponseTooLarge indicates that an RPC response exceeded the configured MaxResponseBytes limit.
	ErrResponseTooLarge = errors.New("aria2g: response exceeds configured size limit")
	// ErrClientClosed indicates that an operation used a closed WebSocket client.
	ErrClientClosed = errors.New("aria2g: WebSocket client is closed")
	// ErrNotificationOverflow indicates that an application did not consume WebSocket notifications quickly enough.
	// The client is closed when this occurs so that notifications are never silently dropped.
	ErrNotificationOverflow = errors.New("aria2g: WebSocket notification buffer is full")
)

// Client communicates with one aria2 RPC server. It is safe for concurrent use. A Client created by DialWebSocket or
// DialWebSocketWithConfig must be closed when no longer needed.
type Client struct {
	endpoint string
	secret   string
	http     *http.Client
	maxBytes int64
	nextID   atomic.Uint64
	ws       *wsTransport
}

// Config controls a Client. HTTPClient is copied before Timeout is applied, so constructors never mutate a caller-owned
// client. A zero Timeout leaves the HTTP client's timeout unchanged. MaxResponseBytes defaults to 16 MiB.
type Config struct {
	// Endpoint is an aria2 base URL or full JSON-RPC URL. An empty value uses DefaultEndpoint. HTTP constructors accept
	// http and https URLs; WebSocket constructors also accept ws and wss and convert HTTP schemes automatically.
	Endpoint string
	// Secret is aria2's RPC secret without the "token:" prefix. An empty value disables token authentication.
	Secret string
	// HTTPClient supplies the transport used for HTTP requests and WebSocket handshakes. A shallow copy is made before
	// applying other Config fields. Nil uses http.DefaultClient.
	HTTPClient *http.Client
	// Timeout replaces HTTPClient.Timeout when nonzero. It also bounds an individual WebSocket write (default 30s).
	// Per-call contexts can stop waiting earlier. Canceling a call after its WebSocket write starts does not interrupt
	// that write; the operation may still execute on the server. A negative value is invalid.
	Timeout time.Duration
	// TLSConfig configures TLS for HTTPS and WSS endpoints. It is cloned before use and requires HTTPClient.Transport
	// to be nil or an *http.Transport.
	TLSConfig *tls.Config
	// MaxResponseBytes limits a single HTTP or WebSocket response. Zero uses DefaultMaxResponseBytes; a negative value
	// is invalid.
	MaxResponseBytes int64
	// NotificationBuffer bounds notifications waiting for the application. If it fills, the WebSocket connection closes
	// with ErrNotificationOverflow rather than dropping events or growing memory without bound. Zero uses
	// DefaultNotificationBuffer.
	NotificationBuffer int
}

// New creates an HTTP client. endpoint may be a full JSON-RPC URL or an aria2 base URL.
func New(endpoint, secret string) (*Client, error) {
	return NewWithConfig(Config{Endpoint: endpoint, Secret: secret})
}

// NewWithConfig creates an HTTP client using cfg. An empty endpoint selects DefaultEndpoint.
func NewWithConfig(cfg Config) (*Client, error) {
	endpoint, err := normalizeEndpoint(cfg.Endpoint, false)
	if err != nil {
		return nil, err
	}

	hc, err := configuredHTTPClient(cfg)
	if err != nil {
		return nil, err
	}

	maxBytes := cfg.MaxResponseBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxResponseBytes
	}

	if maxBytes < 0 {
		return nil, errors.New("aria2g: MaxResponseBytes must not be negative")
	}

	return &Client{endpoint: endpoint, secret: cfg.Secret, http: hc, maxBytes: maxBytes}, nil
}

func normalizeEndpoint(endpoint string, websocketTransport bool) (string, error) {
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}

	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("aria2g: invalid endpoint %q", endpoint)
	}

	if websocketTransport {
		switch u.Scheme {
		case "http":
			u.Scheme = "ws"
		case "https":
			u.Scheme = "wss"
		case "ws", "wss":
		default:
			return "", fmt.Errorf("aria2g: unsupported WebSocket endpoint scheme %q", u.Scheme)
		}
	} else if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("aria2g: unsupported HTTP endpoint scheme %q", u.Scheme)
	}

	if u.Fragment != "" {
		return "", errors.New("aria2g: endpoint must not contain a fragment")
	}

	u.Path = strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(u.Path, "/jsonrpc") {
		u.Path += "/jsonrpc"
	}

	return u.String(), nil
}

func configuredHTTPClient(cfg Config) (*http.Client, error) {
	base := cfg.HTTPClient
	if base == nil {
		base = http.DefaultClient
	}

	hc := *base

	if cfg.Timeout != 0 {
		if cfg.Timeout < 0 {
			return nil, errors.New("aria2g: Timeout must not be negative")
		}
		hc.Timeout = cfg.Timeout
	}

	if cfg.TLSConfig != nil {
		transport := hc.Transport
		if transport == nil {
			transport = http.DefaultTransport
		}

		baseTransport, ok := transport.(*http.Transport)

		if !ok {
			return nil, errors.New("aria2g: TLSConfig requires an *http.Transport")
		}

		cloned := baseTransport.Clone()
		cloned.TLSClientConfig = cfg.TLSConfig.Clone()
		hc.Transport = cloned
	}

	return &hc, nil
}

// Endpoint returns the JSON-RPC endpoint.
func (c *Client) Endpoint() string {
	if c == nil {
		return ""
	}

	return c.endpoint
}

// RPCError is an error returned by aria2.
type RPCError struct {
	// Code is aria2's JSON-RPC error code.
	Code int `json:"code"`
	// Message describes the RPC failure.
	Message string `json:"message"`
	// Data contains optional structured details supplied by aria2.
	Data json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("aria2 RPC error %d: %s", e.Code, e.Message) }

// HTTPError reports a non-2xx response from the RPC endpoint.
type HTTPError struct {
	// StatusCode is the HTTP response status code.
	StatusCode int
	// Status is the complete HTTP response status, such as "503 Service Unavailable".
	Status string
	// Body contains the size-limited, whitespace-trimmed response body.
	Body string
}

func (e *HTTPError) Error() string {
	if e.Body == "" {
		return "aria2g: HTTP " + e.Status
	}

	return fmt.Sprintf("aria2g: HTTP %s: %s", e.Status, e.Body)
}

type request struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params,omitempty"`
}

type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      uint64          `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type wireMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *uint64         `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *RPCError       `json:"error"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type multiCallRequest struct {
	MethodName string `json:"methodName"`
	Params     []any  `json:"params"`
}

// MethodCall is one request for Batch or MultiCall. Params do not include the authentication token; it is added
// automatically to aria2.* methods.
type MethodCall struct {
	// Method is a fully-qualified RPC method or an unqualified aria2 method.
	Method string
	// Params contains method parameters without the authentication token.
	Params []any
}

func (c *Client) makeRequest(method string, params []any) (request, error) {
	if c == nil {
		return request{}, errors.New("aria2g: nil client")
	}

	if method == "" {
		return request{}, errors.New("aria2g: empty method")
	}

	if !strings.Contains(method, ".") {
		method = "aria2." + method
	}

	if c.secret != "" && strings.HasPrefix(method, "aria2.") {
		copied := make([]any, len(params)+1)
		copied[0] = "token:" + c.secret
		copy(copied[1:], params)
		params = copied
	} else if len(params) > 0 {
		params = append([]any(nil), params...)
	} else {
		params = nil
	}

	return request{JSONRPC: "2.0", ID: c.nextID.Add(1), Method: method, Params: params}, nil
}

// Call invokes a fully-qualified aria2 method (for example, "aria2.tellActive"). Unqualified names are prefixed with
// "aria2.". result must be a non-nil pointer. The secret token is inserted automatically.
func (c *Client) Call(ctx context.Context, method string, result any, params ...any) error {
	if ctx == nil {
		return errors.New("aria2g: nil context")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := validateResult(result); err != nil {
		return err
	}

	req, err := c.makeRequest(method, params)
	if err != nil {
		return err
	}

	var rpc response

	if c.ws != nil {
		rpc, err = c.ws.call(ctx, req)
	} else {
		err = c.doHTTP(ctx, req, &rpc)
	}

	if err != nil {
		return err
	}

	return decodeResponse(req.ID, rpc, result)
}

func validateResult(result any) error {
	if result == nil {
		return errors.New("aria2g: result must be a non-nil pointer")
	}

	v := reflect.ValueOf(result)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return errors.New("aria2g: result must be a non-nil pointer")
	}

	return nil
}

func decodeResponse(expectedID uint64, rpc response, result any) error {
	if rpc.ID != expectedID {
		return fmt.Errorf("aria2g: response ID %d does not match request ID %d", rpc.ID, expectedID)
	}

	if rpc.JSONRPC != "" && rpc.JSONRPC != "2.0" {
		return fmt.Errorf("aria2g: unsupported JSON-RPC version %q", rpc.JSONRPC)
	}

	if rpc.Error != nil {
		if rpc.Result != nil {
			return errors.New("aria2g: response has both result and error")
		}
		return rpc.Error
	}

	if rpc.Result == nil {
		return errors.New("aria2g: response has neither result nor error")
	}

	if err := json.Unmarshal(rpc.Result, result); err != nil {
		return fmt.Errorf("aria2g: decode result: %w", err)
	}

	return nil
}

func (c *Client) doHTTP(ctx context.Context, payload, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("aria2g: encode request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("aria2g: create request: %w", err)
	}

	// Prevent net/http from replaying the request body on a 307 or 308 redirect. The body may contain aria2's secret
	// token and must not be sent to a redirect target.
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("aria2g: request: %w", err)
	}
	defer resp.Body.Close()

	data, err := readHTTPResponse(resp.Body, c.maxBytes, resp.ContentLength)
	if err != nil {
		return err
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		if req, ok := payload.(request); ok {
			var rpc response
			if json.Unmarshal(data, &rpc) == nil && rpc.Error != nil {
				var result json.RawMessage
				err := decodeResponse(req.ID, rpc, &result)
				if err == rpc.Error {
					return err
				}
			}
		}

		return &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status, Body: strings.TrimSpace(string(data))}
	}

	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("aria2g: decode response: %w", err)
	}

	return nil
}

func readHTTPResponse(r io.Reader, limit, contentLength int64) ([]byte, error) {
	// Content-Length is only a sizing hint. Cap preallocation and keep enforcing the limit on bytes actually read.
	if contentLength <= 0 || contentLength > limit || contentLength > 1<<20 {
		return readLimited(r, limit)
	}
	reader := r
	if limit < math.MaxInt64 {
		reader = io.LimitReader(r, limit+1)
	}
	var buffer bytes.Buffer
	// ReadFrom reserves MinRead bytes before checking EOF, so leave room for that final read without another growth.
	buffer.Grow(int(contentLength) + bytes.MinRead)
	if _, err := buffer.ReadFrom(reader); err != nil {
		return nil, fmt.Errorf("aria2g: read response: %w", err)
	}

	if int64(buffer.Len()) > limit {
		return nil, ErrResponseTooLarge
	}

	return buffer.Bytes(), nil
}

func readLimited(r io.Reader, limit int64) ([]byte, error) {
	reader := r

	if limit < math.MaxInt64 {
		reader = io.LimitReader(r, limit+1)
	}

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("aria2g: read response: %w", err)
	}

	if int64(len(data)) > limit {
		return nil, ErrResponseTooLarge
	}

	return data, nil
}

func (c *Client) call(ctx context.Context, method string, out any, params ...any) error {
	return c.Call(ctx, "aria2."+method, out, params...)
}

// BatchResult is one result from Batch. Exactly one of Result and Error is set.
type BatchResult struct {
	// Result contains the raw successful result for decoding with Decode.
	Result json.RawMessage
	// Error contains the per-call RPC failure, if any.
	Error *RPCError
}

// Decode unmarshals a successful batch result into dst, which must be a non-nil pointer. If the call failed, Decode
// returns its RPCError.
func (r BatchResult) Decode(dst any) error {
	if r.Error != nil {
		return r.Error
	}

	if r.Result == nil {
		return errors.New("aria2g: empty batch result")
	}

	if err := validateResult(dst); err != nil {
		return err
	}

	if err := json.Unmarshal(r.Result, dst); err != nil {
		return fmt.Errorf("aria2g: decode batch result: %w", err)
	}

	return nil
}

// Batch sends native JSON-RPC batch requests in one HTTP request or WebSocket message. Results are returned in call
// order even if the server reorders them. Per-call RPC failures are stored in BatchResult.Error.
func (c *Client) Batch(ctx context.Context, calls []MethodCall) ([]BatchResult, error) {
	if ctx == nil {
		return nil, errors.New("aria2g: nil context")
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if c == nil {
		return nil, errors.New("aria2g: nil client")
	}

	if len(calls) == 0 {
		return []BatchResult{}, nil
	}

	requests := make([]request, len(calls))

	for i := range calls {
		req, err := c.makeRequest(calls[i].Method, calls[i].Params)
		if err != nil {
			return nil, fmt.Errorf("aria2g: batch call %d: %w", i, err)
		}

		requests[i] = req
	}

	var responses []response
	var err error

	if c.ws != nil {
		responses, err = c.ws.batch(ctx, requests)
	} else {
		err = c.doHTTP(ctx, requests, &responses)
	}

	if err != nil {
		return nil, err
	}

	return orderBatchResults(requests, responses)
}

func orderBatchResults(requests []request, responses []response) ([]BatchResult, error) {
	if len(responses) != len(requests) {
		return nil, fmt.Errorf("aria2g: received %d batch responses for %d requests", len(responses), len(requests))
	}

	indexByID := make(map[uint64]int, len(requests))
	for i, req := range requests {
		indexByID[req.ID] = i
	}

	results := make([]BatchResult, len(requests))

	for _, rpc := range responses {
		if rpc.JSONRPC != "" && rpc.JSONRPC != "2.0" {
			return nil, fmt.Errorf("aria2g: unsupported JSON-RPC version %q", rpc.JSONRPC)
		}

		index, ok := indexByID[rpc.ID]

		if !ok {
			return nil, fmt.Errorf("aria2g: unexpected response ID %d", rpc.ID)
		}

		if results[index].Result != nil || results[index].Error != nil {
			return nil, fmt.Errorf("aria2g: duplicate response ID %d", rpc.ID)
		}

		if rpc.Error == nil && rpc.Result == nil {
			return nil, fmt.Errorf("aria2g: response %d has neither result nor error", rpc.ID)
		}

		if rpc.Error != nil && rpc.Result != nil {
			return nil, fmt.Errorf("aria2g: response %d has both result and error", rpc.ID)
		}

		results[index] = BatchResult{Result: rpc.Result, Error: rpc.Error}
	}

	return results, nil
}

// MultiCall invokes several methods through system.multicall in one request. Successful slots retain system.multicall's
// one-element array wrapper; sub-call errors are represented by aria2's fault object in their slot. Batch is usually
// more convenient because it separates per-call errors.
func (c *Client) MultiCall(ctx context.Context, calls []MethodCall) ([]json.RawMessage, error) {
	if c == nil {
		return nil, errors.New("aria2g: nil client")
	}

	requests, err := c.makeMultiCallRequests(calls)
	if err != nil {
		return nil, err
	}

	var result []json.RawMessage

	if err := c.Call(ctx, "system.multicall", &result, requests); err != nil {
		return nil, err
	}

	return result, nil
}

func (c *Client) makeMultiCallRequests(calls []MethodCall) ([]multiCallRequest, error) {
	requests := make([]multiCallRequest, len(calls))

	for i, call := range calls {
		if call.Method == "" {
			return nil, fmt.Errorf("aria2g: call %d has an empty method", i)
		}

		method := call.Method

		if !strings.Contains(method, ".") {
			method = "aria2." + method
		}

		if c.secret != "" && strings.HasPrefix(method, "aria2.") {
			params := make([]any, len(call.Params)+1)
			params[0] = "token:" + c.secret
			copy(params[1:], call.Params)
			requests[i] = multiCallRequest{MethodName: method, Params: params}
		} else {
			params := make([]any, len(call.Params))
			copy(params, call.Params)
			requests[i] = multiCallRequest{MethodName: method, Params: params}
		}
	}

	return requests, nil
}

// Notification is an aria2 server-initiated WebSocket notification. Params is the raw JSON array supplied by aria2.
// DecodeEvent decodes its standard event.
type Notification struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

// Event identifies the download associated with an aria2 notification.
type Event struct {
	GID string `json:"gid"`
}

// DecodeEvent decodes the single download event in n.Params.
func (n Notification) DecodeEvent() (Event, error) {
	var events []Event

	if err := json.Unmarshal(n.Params, &events); err != nil {
		return Event{}, fmt.Errorf("aria2g: decode notification: %w", err)
	}

	if len(events) != 1 {
		return Event{}, fmt.Errorf("aria2g: notification has %d events, want 1", len(events))
	}

	return events[0], nil
}

type wsBatch struct {
	requests  []request
	responses chan []response
}

type wsTransport struct {
	conn          *websocket.Conn
	maxBytes      int64
	writeSlot     chan struct{}
	writeTimeout  time.Duration
	mu            sync.Mutex
	pending       map[uint64]chan response
	batches       map[uint64]*wsBatch
	closed        chan struct{}
	closeOnce     sync.Once
	err           error
	notifications chan Notification
	notifyInput   chan Notification
	notifyBuffer  int
}

// DialWebSocket connects using aria2's WebSocket JSON-RPC transport. The returned Client supports all typed methods and
// delivers server notifications through Notifications.
func DialWebSocket(ctx context.Context, endpoint, secret string) (*Client, error) {
	return DialWebSocketWithConfig(ctx, Config{Endpoint: endpoint, Secret: secret})
}

// DialWebSocketWithConfig connects using aria2's WebSocket JSON-RPC transport and the supplied configuration. The
// caller must close the returned Client. Handshake redirects are rejected, even when HTTPClient permits them, so RPC
// credentials cannot be sent to a different endpoint.
func DialWebSocketWithConfig(ctx context.Context, cfg Config) (*Client, error) {
	if ctx == nil {
		return nil, errors.New("aria2g: nil context")
	}

	endpoint, err := normalizeEndpoint(cfg.Endpoint, true)
	if err != nil {
		return nil, err
	}

	hc, err := configuredHTTPClient(cfg)
	if err != nil {
		return nil, err
	}

	maxBytes := cfg.MaxResponseBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxResponseBytes
	}

	if maxBytes < 0 {
		return nil, errors.New("aria2g: MaxResponseBytes must not be negative")
	}

	notifyBuffer := cfg.NotificationBuffer
	if notifyBuffer == 0 {
		notifyBuffer = DefaultNotificationBuffer
	}

	if notifyBuffer < 0 {
		return nil, errors.New("aria2g: NotificationBuffer must not be negative")
	}

	hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	conn, resp, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{
		HTTPClient: hc,
	})
	// websocket.Dial owns the upgraded connection body and closes the original body on handshake errors. It may return
	// a replayable error body, however, so close that body after extracting the status below.
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}

	if err != nil {
		if resp != nil {
			return nil, &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status}
		}
		return nil, fmt.Errorf("aria2g: WebSocket dial: %w", err)
	}

	conn.SetReadLimit(maxBytes)
	writeTimeout := cfg.Timeout
	if writeTimeout == 0 {
		writeTimeout = 30 * time.Second
	}
	ws := &wsTransport{
		conn:          conn,
		maxBytes:      maxBytes,
		writeSlot:     make(chan struct{}, 1),
		writeTimeout:  writeTimeout,
		pending:       make(map[uint64]chan response),
		batches:       make(map[uint64]*wsBatch),
		closed:        make(chan struct{}),
		notifications: make(chan Notification),
		notifyInput:   make(chan Notification),
		notifyBuffer:  notifyBuffer,
	}

	c := &Client{endpoint: endpoint, secret: cfg.Secret, http: hc, maxBytes: maxBytes, ws: ws}

	go ws.dispatchNotifications()
	go ws.readLoop()

	return c, nil
}

// Notifications returns the notification stream for a WebSocket client. It returns nil for an HTTP client. The channel
// closes when the client closes.
func (c *Client) Notifications() <-chan Notification {
	if c == nil || c.ws == nil {
		return nil
	}

	return c.ws.notifications
}

// Close closes a WebSocket client. It is a no-op for an HTTP client.
func (c *Client) Close() error {
	if c == nil || c.ws == nil {
		return nil
	}

	c.ws.finish(ErrClientClosed)

	return c.ws.conn.Close(websocket.StatusNormalClosure, "")
}

func (ws *wsTransport) call(ctx context.Context, req request) (response, error) {
	ch := make(chan response, 1)

	if err := ws.register(req.ID, ch); err != nil {
		return response{}, err
	}

	body, err := json.Marshal(req)
	if err != nil {
		ws.unregister(req.ID)
		return response{}, fmt.Errorf("aria2g: encode request: %w", err)
	}

	if err := ws.write(ctx, body); err != nil {
		ws.unregister(req.ID)
		return response{}, fmt.Errorf("aria2g: WebSocket write: %w", err)
	}

	select {
	case rpc := <-ch:
		return rpc, nil
	case <-ctx.Done():
		ws.unregister(req.ID)
		return response{}, ctx.Err()
	case <-ws.closed:
		return response{}, ws.closeError()
	}
}

func (ws *wsTransport) batch(ctx context.Context, requests []request) ([]response, error) {
	batch := &wsBatch{
		requests:  requests,
		responses: make(chan []response, 1),
	}
	ws.mu.Lock()
	select {
	case <-ws.closed:
		ws.mu.Unlock()

		return nil, ws.closeError()
	default:
	}
	for _, req := range requests {
		ws.batches[req.ID] = batch
	}
	ws.mu.Unlock()
	defer func() {
		ws.mu.Lock()
		for _, req := range requests {
			delete(ws.batches, req.ID)
		}
		ws.mu.Unlock()
	}()

	body, err := json.Marshal(requests)
	if err == nil {
		err = ws.write(ctx, body)
	}

	if err != nil {
		return nil, fmt.Errorf("aria2g: WebSocket batch write: %w", err)
	}

	select {
	case responses := <-batch.responses:
		return responses, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ws.closed:
		return nil, ws.closeError()
	}
}

func (ws *wsTransport) write(ctx context.Context, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case ws.writeSlot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-ws.closed:
		return ws.closeError()
	}

	if err := ctx.Err(); err != nil {
		<-ws.writeSlot

		return err
	}

	// Only one write goroutine may run at a time. Caller cancellation releases the caller, while the transport's own
	// deadline bounds the write and Close interrupts it by closing the connection.
	done := make(chan error, 1)
	go func() {
		defer func() {
			<-ws.writeSlot
		}()
		writeCtx, cancel := context.WithTimeout(context.Background(), ws.writeTimeout)
		defer cancel()
		err := ws.conn.Write(writeCtx, websocket.MessageText, body)
		if err != nil {
			ws.fail(fmt.Errorf("aria2g: WebSocket write: %w", err))
		}
		done <- err
	}()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-ws.closed:
		return ws.closeError()
	}
}

func (ws *wsTransport) register(id uint64, ch chan response) error {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	select {
	case <-ws.closed:
		if ws.err != nil {
			return ws.err
		}

		return ErrClientClosed
	default:
	}

	ws.pending[id] = ch

	return nil
}

func (ws *wsTransport) unregister(id uint64) {
	ws.mu.Lock()
	delete(ws.pending, id)
	ws.mu.Unlock()
}

func (ws *wsTransport) readLoop() {
	for {
		kind, data, err := ws.conn.Read(context.Background())
		if err != nil {
			if errors.Is(err, websocket.ErrMessageTooBig) {
				err = errors.Join(ErrResponseTooLarge, err)
			}
			ws.fail(fmt.Errorf("aria2g: WebSocket read: %w", err))
			return
		}

		if kind != websocket.MessageText {
			ws.fail(errors.New("aria2g: received non-text WebSocket message"))
			return
		}

		data = bytes.TrimSpace(data)
		if len(data) == 0 {
			ws.fail(errors.New("aria2g: received empty WebSocket message"))
			return
		}

		if data[0] == '[' {
			var responses []response
			if err := json.Unmarshal(data, &responses); err != nil {
				ws.fail(fmt.Errorf("aria2g: decode WebSocket batch: %w", err))
				return
			}

			if err := ws.routeBatch(responses); err != nil {
				ws.fail(err)
				return
			}
		} else if err := ws.route(data); err != nil {
			ws.fail(err)
			return
		}
	}
}

func (ws *wsTransport) routeBatch(responses []response) error {
	if len(responses) == 0 {
		return errors.New("aria2g: received empty WebSocket batch")
	}
	ws.mu.Lock()
	defer ws.mu.Unlock()
	var batch *wsBatch
	for _, rpc := range responses {
		if ws.pending[rpc.ID] != nil {
			return fmt.Errorf("aria2g: batch response includes single-call ID %d", rpc.ID)
		}

		if candidate := ws.batches[rpc.ID]; candidate != nil {
			batch = candidate
			break
		}
	}
	// Replies containing only IDs that are no longer pending can arrive after a caller canceled its batch.
	if batch == nil {
		return nil
	}

	if len(responses) != len(batch.requests) {
		return fmt.Errorf("aria2g: received %d batch responses for %d requests", len(responses), len(batch.requests))
	}
	seen := make(map[uint64]struct{}, len(responses))
	for _, rpc := range responses {
		if ws.batches[rpc.ID] != batch {
			return fmt.Errorf("aria2g: unexpected batch response ID %d", rpc.ID)
		}

		if _, duplicate := seen[rpc.ID]; duplicate {
			return fmt.Errorf("aria2g: duplicate response ID %d", rpc.ID)
		}
		seen[rpc.ID] = struct{}{}
	}
	for _, req := range batch.requests {
		delete(ws.batches, req.ID)
	}
	batch.responses <- responses

	return nil
}

func (ws *wsTransport) route(data []byte) error {
	var message wireMessage

	if err := json.Unmarshal(data, &message); err != nil {
		return fmt.Errorf("aria2g: decode WebSocket message: %w", err)
	}

	if message.ID == nil {
		if message.Method == "" {
			return errors.New("aria2g: WebSocket message has neither id nor method")
		}

		select {
		case ws.notifyInput <- Notification{Method: message.Method, Params: message.Params}:
		case <-ws.closed:
		}

		return nil
	}
	rpc := response{
		JSONRPC: message.JSONRPC,
		ID:      *message.ID,
		Result:  message.Result,
		Error:   message.Error,
	}

	ws.mu.Lock()
	if ws.batches[rpc.ID] != nil {
		ws.mu.Unlock()

		return errors.New("aria2g: batch response must be an array")
	}
	ch := ws.pending[rpc.ID]
	delete(ws.pending, rpc.ID)
	ws.mu.Unlock()

	if ch != nil {
		ch <- rpc
	}

	return nil
}

func (ws *wsTransport) fail(err error) {
	if ws.finish(err) {
		_ = ws.conn.CloseNow()
	}
}

func (ws *wsTransport) finish(err error) bool {
	finished := false
	ws.closeOnce.Do(func() {
		ws.mu.Lock()
		ws.err = err
		ws.pending = make(map[uint64]chan response)
		ws.batches = make(map[uint64]*wsBatch)
		close(ws.closed)
		ws.mu.Unlock()
		finished = true
	})

	return finished
}

func (ws *wsTransport) closeError() error {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	if ws.err != nil {
		return ws.err
	}

	return ErrClientClosed
}

func (ws *wsTransport) dispatchNotifications() {
	defer close(ws.notifications)

	queue := make([]Notification, 0)

	for {
		var output chan Notification
		var next Notification
		if len(queue) > 0 {
			output = ws.notifications
			next = queue[0]
		}
		select {
		case notification := <-ws.notifyInput:
			if len(queue) >= ws.notifyBuffer {
				ws.fail(ErrNotificationOverflow)
				return
			}

			queue = append(queue, notification)
		case output <- next:
			queue[0] = Notification{}
			queue = queue[1:]
		case <-ws.closed:
			return
		}
	}
}
