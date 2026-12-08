package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/containerd/containerd/v2/core/remotes/docker"
	"github.com/go-logr/logr"

	"github.com/spegel-org/spegel/pkg/httpx"
	"github.com/spegel-org/spegel/pkg/oci"
)

var errUpstreamRegistryNotConfigured = errors.New("upstream registry is not configured")

type upstreamRegistryConfig struct {
	Host     string `json:"host"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type upstreamRegistry struct {
	headers http.Header
	client  *http.Client
	host    string
}

func configureUpstreamRegistries(cfg PushConfig, transport http.RoundTripper) (map[string]upstreamRegistry, error) {
	if cfg.mode() != upstreamPushSync {
		return nil, nil
	}

	var entries []upstreamRegistryConfig
	if cfg.UpstreamRegistries != "" {
		decoder := json.NewDecoder(strings.NewReader(cfg.UpstreamRegistries))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&entries) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
			return nil, errors.New("PUSH_UPSTREAM_REGISTRIES must be a JSON array of registry entries")
		}
	}
	if len(entries) == 0 {
		return nil, errors.New("PUSH_UPSTREAM_REGISTRIES is required for upstream push")
	}

	commonHeaders := make(http.Header)
	for name, value := range cfg.UpstreamHeaders {
		if !strings.EqualFold(name, httpx.HeaderAuthorization) {
			commonHeaders.Set(name, value)
		}
	}

	upstreams := make(map[string]upstreamRegistry, len(entries))
	for i, entry := range entries {
		u, err := url.Parse("https://" + entry.Host)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Host != entry.Host {
			return nil, fmt.Errorf("upstream registry entry %d must have a host with an optional port", i+1)
		}
		if strings.Contains(entry.Host, ":") {
			if entry.Host != "["+u.Hostname()+"]" || net.ParseIP(u.Hostname()) == nil {
				_, port, err := net.SplitHostPort(entry.Host)
				n, portErr := strconv.ParseUint(port, 10, 16)
				if err != nil || portErr != nil || n == 0 {
					return nil, fmt.Errorf("upstream registry entry %d has an invalid host or port", i+1)
				}
			}
		}
		if _, exists := upstreams[entry.Host]; exists {
			return nil, fmt.Errorf("upstream registry entry %d duplicates a host", i+1)
		}

		headers := commonHeaders.Clone()
		if (entry.Username == "") != (entry.Password == "") || strings.Contains(entry.Username, ":") {
			return nil, fmt.Errorf("upstream registry entry %d has invalid Basic auth credentials", i+1)
		}
		if entry.Username != "" {
			req := http.Request{Header: headers}
			req.SetBasicAuth(entry.Username, entry.Password)
		}
		upstreams[entry.Host] = upstreamRegistry{
			host:    entry.Host,
			headers: headers,
			client:  &http.Client{Transport: upstreamTransport{host: entry.Host, transport: transport}},
		}
	}
	return upstreams, nil
}

func (r *Registry) checkUpstreamNamespace(rw httpx.ResponseWriter, req *http.Request, host string) bool {
	ctx := req.Context()
	log := slog.New(logr.ToSlogHandler(logr.FromContextOrDiscard(ctx)))
	query, err := url.ParseQuery(req.URL.RawQuery)
	if err != nil || len(query["ns"]) != 1 {
		log.WarnContext(ctx, "rejected upstream registry namespace", "ns", query["ns"], "reason", "expected exactly one valid ns")
		rw.WriteError(http.StatusBadRequest, oci.NewDistributionError(oci.ErrCodeNameInvalid, "exactly one upstream registry namespace is required", nil))
		return false
	}
	if _, ok := r.upstreams[host]; !ok {
		log.WarnContext(ctx, "rejected upstream registry namespace", "ns", host, "reason", errUpstreamRegistryNotConfigured.Error())
		rw.WriteError(http.StatusForbidden, oci.NewDistributionError(oci.ErrCodeDenied, errUpstreamRegistryNotConfigured.Error(), nil))
		return false
	}
	return true
}

func (u upstreamRegistry) registryHost() docker.RegistryHost {
	return docker.RegistryHost{
		Scheme:       "https",
		Host:         u.host,
		Path:         "/v2",
		Client:       u.client,
		Authorizer:   docker.NewDockerAuthorizer(docker.WithAuthClient(u.client), docker.WithAuthHeader(u.headers)),
		Capabilities: docker.HostCapabilityPull | docker.HostCapabilityPush,
	}
}

type upstreamTransport struct {
	transport http.RoundTripper
	host      string
}

func (t upstreamTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// The registry client also uses this transport for token requests and upload continuations.
	if req.URL.Scheme != "https" || req.URL.Host != t.host || req.URL.User != nil || req.URL.Opaque != "" ||
		(req.Host != "" && req.Host != t.host) {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, errors.New("upstream request left the configured HTTPS origin")
	}
	return t.transport.RoundTrip(req)
}
