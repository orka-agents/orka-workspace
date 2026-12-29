package workspaceagent

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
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

const (
	maxErrorBodyBytes = 1024
	defaultTimeout    = 30 * time.Second
	schemeHTTP        = "http"
	schemeHTTPS       = "https"
)

// ClientConfig configures a direct or provider-routed workspace-agent client.
type ClientConfig struct {
	Endpoint      string
	CAData        []byte
	AllowInsecure bool
	HTTPClient    *http.Client
	HostHeader    string
	ControlAuth   string
	Timeout       time.Duration
}

// Client calls one workspace-agent endpoint. It is safe for concurrent use.
type Client struct {
	baseURL     *url.URL
	httpClient  *http.Client
	hostHeader  string
	controlAuth string
}

// ErrorReason is a bounded transport/protocol failure reason suitable for metrics.
type ErrorReason string

const (
	ErrorReasonEncodeRequest   ErrorReason = "encode_request"
	ErrorReasonInvalidEndpoint ErrorReason = "invalid_endpoint"
	ErrorReasonCreateRequest   ErrorReason = "create_request"
	ErrorReasonRequestFailed   ErrorReason = "request_failed"
	ErrorReasonStatus          ErrorReason = "status"
	ErrorReasonDecodeResponse  ErrorReason = "decode_response"
	ErrorReasonVersion         ErrorReason = "protocol_version"
)

// Error is a sanitized client failure. It never contains bearer or control tokens.
type Error struct {
	Reason     ErrorReason
	Message    string
	StatusCode int
	Retryable  bool
	Cause      error
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Cause != nil {
		return e.Message + ": " + e.Cause.Error()
	}
	return e.Message
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// NewClient validates transport policy and constructs a workspace-agent client.
func NewClient(config ClientConfig) (*Client, error) {
	parsed, err := parseEndpoint(config.Endpoint, config.AllowInsecure)
	if err != nil {
		return nil, err
	}
	httpClient := &http.Client{}
	if config.HTTPClient != nil {
		*httpClient = *config.HTTPClient
	}
	transport, err := configureWorkspaceTransport(httpClient.Transport, parsed.Scheme, parsed.Hostname(), config.CAData)
	if err != nil {
		return nil, err
	}
	httpClient.Transport = transport
	httpClient.Timeout = cmp.Or(max(config.Timeout, 0), max(httpClient.Timeout, 0), defaultTimeout)
	httpClient.CheckRedirect = rejectWorkspaceAgentRedirect

	return &Client{
		baseURL:     parsed,
		httpClient:  httpClient,
		hostHeader:  strings.TrimSpace(config.HostHeader),
		controlAuth: strings.TrimSpace(config.ControlAuth),
	}, nil
}

func invalidEndpoint(message string) *Error {
	return &Error{Reason: ErrorReasonInvalidEndpoint, Message: message}
}

func parseEndpoint(raw string, allowInsecure bool) (*url.URL, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Scheme == "" || parsed.Hostname() == "" || strings.HasSuffix(parsed.Host, ":") {
		return nil, invalidEndpoint("invalid workspace-agent endpoint")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, invalidEndpoint("workspace-agent endpoint must not contain userinfo, query, or fragment")
	}
	if parsed.Scheme != schemeHTTPS && parsed.Scheme != schemeHTTP {
		return nil, invalidEndpoint("workspace-agent endpoint must use http or https")
	}
	if number, err := strconv.Atoi(cmp.Or(parsed.Port(), "443")); err != nil || number < 1 || number > 65535 {
		return nil, invalidEndpoint("workspace-agent endpoint port must be between 1 and 65535")
	}
	if parsed.Scheme != schemeHTTPS && !allowInsecure {
		return nil, invalidEndpoint("insecure workspace-agent transport is disabled")
	}
	return parsed, nil
}

// Health checks liveness and validates the protocol version.
func (c *Client) Health(ctx context.Context) (*HealthResponse, error) {
	return call(ctx, c, http.MethodGet, HealthPath, nil, anonymous{}, &HealthResponse{})
}

// Capabilities returns bounded workspace-agent capabilities.
func (c *Client) Capabilities(ctx context.Context) (*CapabilitiesResponse, error) {
	return call(ctx, c, http.MethodGet, CapabilitiesPath, nil, anonymous{}, &CapabilitiesResponse{})
}

// ActivateAttachment activates one epoch through the privileged control endpoint.
func (c *Client) ActivateAttachment(ctx context.Context, request AttachmentControlRequest) (*AttachmentControlResponse, error) {
	request.Versioned = NewVersioned()
	return call(ctx, c, http.MethodPut, AttachmentControlPath, request, control{}, &AttachmentControlResponse{})
}

// RevokeAttachment clears epoch before cleanup or Task terminalization.
func (c *Client) RevokeAttachment(ctx context.Context, workspaceUID, bindingGeneration string, epoch int64) (*AttachmentControlResponse, error) {
	request := AttachmentRevocationRequest{Versioned: NewVersioned(), WorkspaceUID: workspaceUID, BindingGeneration: bindingGeneration}
	return call(ctx, c, http.MethodDelete, AttachmentRevocationPath(strconv.FormatInt(epoch, 10)), request, control{}, &AttachmentControlResponse{})
}

// Exec starts or returns the existing state of an idempotent operation.
func (c *Client) Exec(ctx context.Context, credentials AttachmentCredentials, request ExecRequest) (*ExecResponse, error) {
	request.Versioned = NewVersioned()
	return call(ctx, c, http.MethodPost, ExecPath, request, credentials, &ExecResponse{})
}

// ExecStatus returns retained operation state/result.
func (c *Client) ExecStatus(ctx context.Context, credentials AttachmentCredentials, operationID string) (*ExecResponse, error) {
	return call(ctx, c, http.MethodGet, ExecStatusPath(operationID), nil, credentials, &ExecResponse{})
}

// Cancel requests cancellation of a running operation.
func (c *Client) Cancel(ctx context.Context, credentials AttachmentCredentials, operationID string) (*CancelResponse, error) {
	return call(ctx, c, http.MethodPost, ExecCancelPath(operationID), NewVersioned(), credentials, &CancelResponse{})
}

// Upload writes files with path+digest idempotency.
func (c *Client) Upload(ctx context.Context, credentials AttachmentCredentials, request UploadRequest) (*UploadResponse, error) {
	request.Versioned = NewVersioned()
	return call(ctx, c, http.MethodPut, FilesPath, request, credentials, &UploadResponse{})
}

// Download reads selected workspace files.
func (c *Client) Download(ctx context.Context, credentials AttachmentCredentials, request DownloadRequest) (*DownloadResponse, error) {
	request.Versioned = NewVersioned()
	return call(ctx, c, http.MethodPost, FilesDownloadPath, request, credentials, &DownloadResponse{})
}

// Scrub runs privileged idempotent cleanup after attachment revocation.
func (c *Client) Scrub(ctx context.Context, request ScrubRequest) (*ScrubResponse, error) {
	request.Versioned = NewVersioned()
	return call(ctx, c, http.MethodPost, ScrubPath, request, control{}, &ScrubResponse{})
}

// Reset runs a privileged idempotent reset after attachment revocation.
func (c *Client) Reset(ctx context.Context, request ResetRequest) (*ResetResponse, error) {
	request.Versioned = NewVersioned()
	return call(ctx, c, http.MethodPost, ResetPath, request, control{}, &ResetResponse{})
}

func configureWorkspaceTransport(roundTripper http.RoundTripper, scheme, hostname string, caData []byte) (http.RoundTripper, error) {
	if roundTripper == nil {
		roundTripper = http.DefaultTransport
	}
	transport, ok := roundTripper.(*http.Transport)
	if !ok {
		if scheme == schemeHTTPS || len(caData) > 0 {
			return nil, invalidEndpoint("custom HTTPS workspace-agent transport must use *http.Transport")
		}
		return roundTripper, nil
	}
	clone := transport.Clone()
	if scheme != schemeHTTPS {
		return clone, nil
	}
	if clone.DialTLSContext != nil || clone.DialTLS != nil { //nolint:staticcheck // Reject the deprecated override too.
		return nil, invalidEndpoint("custom TLS dialers are not allowed for workspace-agent transport")
	}
	if clone.TLSClientConfig == nil {
		clone.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	config := clone.TLSClientConfig
	if config.InsecureSkipVerify {
		return nil, invalidEndpoint("TLS verification cannot be disabled for workspace-agent transport")
	}
	if config.ServerName != "" && !strings.EqualFold(config.ServerName, hostname) {
		return nil, invalidEndpoint("workspace-agent TLS server name must match the endpoint host")
	}
	config.ServerName = hostname
	config.MinVersion = max(config.MinVersion, tls.VersionTLS12)
	if len(caData) == 0 {
		return clone, nil
	}
	roots := x509.NewCertPool()
	if config.RootCAs != nil {
		roots = config.RootCAs.Clone()
	} else if system, err := x509.SystemCertPool(); err == nil {
		roots = system
	}
	if !roots.AppendCertsFromPEM(caData) {
		return nil, invalidEndpoint("invalid workspace-agent CA data")
	}
	config.RootCAs = roots
	return clone, nil
}

func rejectWorkspaceAgentRedirect(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

// authorization is how one request authenticates. It is a closed set:
// anonymous, control, or AttachmentCredentials.
//
//sumtype:decl
type authorization interface{ authorization() }

type (
	anonymous struct{}
	control   struct{}
)

func (anonymous) authorization()             {}
func (control) authorization()               {}
func (AttachmentCredentials) authorization() {}

// authorize sets credential headers and returns the attachment bearer, which
// must be redacted from any error.
func (c *Client) authorize(header http.Header, auth authorization) (bearer string, err error) {
	switch auth := auth.(type) {
	case anonymous:
	case control:
		if c.controlAuth == "" {
			return "", &Error{Reason: ErrorReasonCreateRequest, Message: "workspace-agent control credential is unavailable"}
		}
		header.Set("Authorization", "Bearer "+c.controlAuth)
	case AttachmentCredentials:
		if strings.TrimSpace(auth.Bearer) == "" || strings.TrimSpace(auth.WorkspaceUID) == "" || auth.Epoch <= 0 {
			return "", &Error{Reason: ErrorReasonCreateRequest, Message: "workspace-agent attachment credentials are incomplete"}
		}
		header.Set("Authorization", "Bearer "+auth.Bearer)
		header.Set(WorkspaceUIDHeader, auth.WorkspaceUID)
		header.Set(AttachmentEpochHeader, strconv.FormatInt(auth.Epoch, 10))
		return auth.Bearer, nil
	}
	return "", nil
}

// versioned is any response body, all of which embed Versioned.
type versioned interface{ version() string }

func (v Versioned) version() string { return v.ProtocolVersion }

const maxResponseBytes = 256 << 20

// call performs one request and decodes its versioned response into out.
func call[T versioned](ctx context.Context, c *Client, method, path string, body any, auth authorization, out T) (T, error) {
	var none T
	req, err := c.newRequest(ctx, method, path, body)
	if err != nil {
		return none, err
	}
	bearer, err := c.authorize(req.Header, auth)
	if err != nil {
		return none, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		// The transport error can carry the endpoint and headers.
		return none, &Error{Reason: ErrorReasonRequestFailed, Message: "workspace-agent request failed", Retryable: true, Cause: errors.New("transport error")}
	}
	defer resp.Body.Close() //nolint:errcheck // The response was already read or rejected.
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		message := cmp.Or(redactSensitive(readErrorMessage(resp.Body), c.controlAuth, bearer), http.StatusText(resp.StatusCode))
		return none, &Error{
			Reason:     ErrorReasonStatus,
			Message:    fmt.Sprintf("workspace-agent returned status %d: %s", resp.StatusCode, message),
			StatusCode: resp.StatusCode,
			Retryable:  resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError,
		}
	}
	if resp.StatusCode == http.StatusNoContent {
		return none, &Error{Reason: ErrorReasonDecodeResponse, Message: "workspace-agent response body is required", StatusCode: resp.StatusCode}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(out); err != nil {
		return none, &Error{
			Reason: ErrorReasonDecodeResponse, Message: "failed to decode workspace-agent response",
			Retryable: errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF), Cause: err,
		}
	}
	if out.version() != ProtocolVersion {
		return none, &Error{Reason: ErrorReasonVersion, Message: "workspace-agent response protocol version is incompatible"}
	}
	return out, nil
}

func (c *Client) newRequest(ctx context.Context, method, path string, body any) (*http.Request, error) {
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, &Error{Reason: ErrorReasonEncodeRequest, Message: "failed to encode workspace-agent request", Cause: err}
		}
		payload = bytes.NewReader(data)
	}
	endpoint := *c.baseURL
	// Routes already escape dynamic path segments. Keep that encoding and any
	// escaped endpoint prefix instead of escaping percent signs a second time.
	endpoint.RawPath = strings.TrimSuffix(c.baseURL.EscapedPath(), "/") + path
	decoded, err := url.PathUnescape(endpoint.RawPath)
	if err != nil {
		return nil, &Error{Reason: ErrorReasonCreateRequest, Message: "failed to create workspace-agent request", Cause: err}
	}
	endpoint.Path = decoded
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), payload)
	if err != nil {
		return nil, &Error{Reason: ErrorReasonCreateRequest, Message: "failed to create workspace-agent request", Cause: err}
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Host = cmp.Or(c.hostHeader, req.Host)
	return req, nil
}

func redactSensitive(message string, values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			message = strings.ReplaceAll(message, value, "[redacted]")
		}
	}
	return message
}

func readErrorMessage(body io.Reader) string {
	data, err := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}
