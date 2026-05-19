package proxy

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/net/http2"

	"github.com/andydunstall/piko/pkg/log"
	"github.com/andydunstall/piko/server/upstream"
)

type contextKey int

const (
	endpointContextKey contextKey = iota
	upstreamContextKey
)

type h2cTransport struct {
	*http2.Transport
}

func (t *h2cTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := t.Transport.RoundTrip(req)
	if err == nil && res != nil && res.Body != nil {
		res.Body = &h2cBodyWrapper{ReadCloser: res.Body, t: t.Transport}
	}
	return res, err
}

type h2cBodyWrapper struct {
	io.ReadCloser
	t *http2.Transport
}

// Close closes the response body and then closes all idle connections on the
// underlying http2.Transport. This ensures that the logical HTTP/2 connection
// is closed immediately after the request completes, simulating DisableKeepAlives=true.
func (w *h2cBodyWrapper) Close() error {
	err := w.ReadCloser.Close()
	w.t.CloseIdleConnections()
	return err
}

// HTTPProxy proxies HTTP traffic to upsteam listeners.
type HTTPProxy struct {
	upstreams upstream.Manager

	proxy *httputil.ReverseProxy

	timeout time.Duration

	logger log.Logger
}

func NewHTTPProxy(
	upstreams upstream.Manager,
	timeout time.Duration,
	h2c bool,
	logger log.Logger,
) *HTTPProxy {
	rp := &HTTPProxy{
		upstreams: upstreams,
		timeout:   timeout,
		logger:    logger.WithSubsystem("proxy.http"),
	}

	var transport http.RoundTripper
	if h2c {
		t := &http2.Transport{
			AllowHTTP: true,
			DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
				return rp.dialUpstream(ctx, network, addr)
			},
		}
		transport = &h2cTransport{Transport: t}
	} else {
		transport = &http.Transport{
			DialContext: rp.dialUpstream,
			// 'connections' to the upstream are multiplexed over a single TCP
			// connection so theres no overhead to creating new connections,
			// therefore it doesn't make sense to keep them alive.
			DisableKeepAlives: true,
		}
	}

	rp.proxy = &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = "http"
			req.URL.Host = req.Context().Value(endpointContextKey).(string)
		},
		Transport:    transport,
		ErrorLog:     logger.StdLogger(zapcore.WarnLevel),
		ErrorHandler: rp.errorHandler,
	}

	return rp
}

func (p *HTTPProxy) ServeHTTP(w http.ResponseWriter, r *http.Request, endpointID string) {
	// Whether the request was forwarded from another Piko node.
	forwarded := r.Header.Get("x-piko-forward") == "true"

	// If there is a connected upstream, attempt to forward the request to one
	// of those upstreams. Note this includes remote nodes that are reporting
	// they have an available upstream. We don't allow multiple hops, so if
	// forwarded is true we only select from local nodes.
	upstream, ok := p.upstreams.Select(endpointID, !forwarded)
	if !ok {
		p.logger.Warn(
			"no available upstreams",
			zap.String("endpoint-id", endpointID),
		)

		_ = errorResponse(w, http.StatusBadGateway, "no available upstreams")
		return
	}

	p.ServeHTTPWithUpstream(w, r, endpointID, upstream)
}

func (p *HTTPProxy) ServeHTTPWithUpstream(
	w http.ResponseWriter,
	r *http.Request,
	endpointID string,
	upstream upstream.Upstream,
) {
	if p.timeout != 0 && r.Header.Get("upgrade") != "websocket" {
		ctx, cancel := context.WithTimeout(r.Context(), p.timeout)
		defer cancel()

		r = r.WithContext(ctx)
	}

	r.Header.Set("x-piko-forward", "true")

	r = r.WithContext(context.WithValue(r.Context(), endpointContextKey, endpointID))

	// Add the upstream to the context to pass to 'DialContext'.
	r = r.WithContext(context.WithValue(r.Context(), upstreamContextKey, upstream))

	p.proxy.ServeHTTP(w, r)
}

func (p *HTTPProxy) dialUpstream(ctx context.Context, _, _ string) (net.Conn, error) {
	// As a bit of a hack to work with http.Transport, we add the upstream
	// to the dial context.
	u := ctx.Value(upstreamContextKey).(upstream.Upstream)
	c, err := u.Dial()
	if err != nil && errors.Is(err, upstream.ErrGone) {
		// If the upstream is no longer accepting connections, remove it.
		p.upstreams.RemoveConn(u)
	}
	return c, err
}

func (p *HTTPProxy) errorHandler(w http.ResponseWriter, _ *http.Request, err error) {
	p.logger.Warn("proxy request", zap.Error(err))

	if errors.Is(err, context.DeadlineExceeded) {
		_ = errorResponse(w, http.StatusGatewayTimeout, "upstream timeout")
		return
	}
	_ = errorResponse(w, http.StatusBadGateway, "upstream unreachable")
}

type errorMessage struct {
	Error string `json:"error"`
}

func errorResponse(w http.ResponseWriter, statusCode int, message string) error {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(statusCode)

	m := &errorMessage{
		Error: message,
	}
	return json.NewEncoder(w).Encode(m)
}
