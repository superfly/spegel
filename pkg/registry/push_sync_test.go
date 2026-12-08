package registry

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	contentapi "github.com/containerd/containerd/api/services/content/v1"
	"github.com/containerd/containerd/api/services/images/v1"
	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/metadata"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/containerd/v2/plugins/content/local"
	"github.com/containerd/containerd/v2/plugins/services/content/contentserver"
	"github.com/containerd/errdefs"
	"github.com/go-logr/logr"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/grpc"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/spegel-org/spegel/pkg/oci"
	"github.com/spegel-org/spegel/pkg/routing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestUpstreamRegistrySelection(t *testing.T) {
	t.Parallel()
	const firstHost = "registry.fly.io"
	const secondHost = "registry2.fly.io"
	for _, tc := range []struct {
		name, method, query, host, password string
		status                              int
	}{
		{name: "first registry", method: http.MethodHead, query: "ns=" + firstHost, host: firstHost, password: "first", status: http.StatusOK},
		{name: "second registry", method: http.MethodHead, query: "ns=" + secondHost, host: secondHost, password: "second", status: http.StatusOK},
		{name: "unknown HEAD namespace", method: http.MethodHead, query: "ns=unconfigured.invalid", status: http.StatusForbidden},
		{name: "unknown push namespace", method: http.MethodPost, query: "ns=unconfigured.invalid", status: http.StatusForbidden},
		{name: "ambiguous namespace", method: http.MethodHead, query: "ns=" + firstHost + "&ns=" + secondHost, status: http.StatusBadRequest},
		{name: "missing push namespace", method: http.MethodPost, status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				assert.Equal(t, tc.host, req.URL.Host)
				assert.Equal(t, "https", req.URL.Scheme)
				user, password, ok := req.BasicAuth()
				assert.True(t, ok)
				assert.Equal(t, "service", user)
				assert.Equal(t, tc.password, password)
				return &http.Response{StatusCode: http.StatusOK, Request: req, Body: http.NoBody}, nil
			})
			reg, err := NewRegistry(nil, nil, WithUpstreamTransport(transport), WithPushConfig(PushConfig{
				Enabled: true, Upstream: true,
				UpstreamRegistries: `[{"host":"registry.fly.io","username":"service","password":"first"},{"host":"registry2.fly.io","username":"service","password":"second"}]`,
			}))
			require.NoError(t, err)
			path := "/v2/example/blobs/" + digest.FromString("layer").String()
			if tc.method == http.MethodPost {
				path = "/v2/example/blobs/uploads/"
			}
			ctx := context.WithValue(t.Context(), http.LocalAddrContextKey, &net.TCPAddr{IP: net.IPv6loopback, Port: 5000})
			req := httptest.NewRequestWithContext(ctx, tc.method, path+"?"+tc.query, nil)
			req.RemoteAddr = "[::1]:1234"
			req.Header.Set(HeaderSpegelPreferUpstream, "true")
			rec := httptest.NewRecorder()
			var logs bytes.Buffer
			log := logr.FromSlogHandler(slog.NewJSONHandler(&logs, nil))
			reg.Handler(log).ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
			if tc.host == "" {
				assert.Zero(t, calls)
				assert.Contains(t, logs.String(), `"level":"WARN","msg":"rejected upstream registry namespace"`)
				switch tc.status {
				case http.StatusForbidden:
					assert.Contains(t, logs.String(), `"ns":"unconfigured.invalid"`)
				case http.StatusBadRequest:
					if tc.query != "" {
						assert.Contains(t, logs.String(), `"ns":["registry.fly.io","registry2.fly.io"]`)
					}
				}
			} else {
				assert.Equal(t, 1, calls)
				assert.Empty(t, logs.String())
			}
		})
	}
}

func TestUpstreamRedirectStaysOnSelectedOrigin(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		location string
		allowed  bool
	}{
		{location: "/v2/redirected", allowed: true},
		{location: "https://registry2.fly.io/v2/redirected"},
		{location: "https://registry.fly.io:8443/v2/redirected"},
		{location: "http://registry.fly.io/v2/redirected"},
	} {
		t.Run(tc.location, func(t *testing.T) {
			t.Parallel()
			var calls int
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					return &http.Response{
						StatusCode: http.StatusTemporaryRedirect,
						Header:     http.Header{"Location": {tc.location}},
						Request:    req,
						Body:       http.NoBody,
					}, nil
				}
				assert.Equal(t, "registry.fly.io", req.URL.Host)
				assert.Equal(t, "https", req.URL.Scheme)
				user, password, ok := req.BasicAuth()
				assert.True(t, ok)
				assert.Equal(t, "service", user)
				assert.Equal(t, "first", password)
				return &http.Response{StatusCode: http.StatusOK, Request: req, Body: http.NoBody}, nil
			})
			reg, err := NewRegistry(nil, nil, WithUpstreamTransport(transport), WithPushConfig(PushConfig{
				Enabled: true, Upstream: true,
				UpstreamRegistries: `[{"host":"registry.fly.io","username":"service","password":"first"},{"host":"registry2.fly.io","username":"service","password":"second"}]`,
			}))
			require.NoError(t, err)
			dist := oci.DistributionPath{
				Kind:      oci.DistributionKindBlob,
				Reference: oci.Reference{Registry: "registry.fly.io", Repository: "example", Digest: digest.FromString("layer")},
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodHead, "/", nil)
			resp, err := reg.upstreamHead(req, dist)
			if tc.allowed {
				require.NoError(t, err)
				resp.Body.Close()
				assert.Equal(t, 2, calls)
			} else {
				require.ErrorContains(t, err, "left the configured HTTPS origin")
				assert.Equal(t, 1, calls)
			}
		})
	}
}

func TestSyncDigestHead(t *testing.T) {
	t.Parallel()
	data := []byte("in Spegel")
	dgst := digest.FromBytes(data)
	for _, tc := range []struct {
		name, mode, endpoint, method, reference string
		marked, local, localOnly, cancelRequest bool
		upstreamStatus, status                  int
	}{
		{name: "direct pull", mode: "sync", local: true, status: http.StatusOK},
		{name: "upstream disabled", localOnly: true, marked: true, local: true, status: http.StatusOK},
		{name: "remote marker", mode: "sync", marked: true, status: http.StatusOK},
		{name: "exists upstream", marked: true, local: true, upstreamStatus: http.StatusOK, status: http.StatusOK},
		{name: "tag lookup", endpoint: "manifests", reference: "v1", mode: "sync", marked: true, local: true, status: http.StatusOK},
		{name: "manifest GET", endpoint: "manifests", method: http.MethodGet, mode: "sync", marked: true, local: true, status: http.StatusOK},
		{name: "manifest exists", endpoint: "manifests", mode: "sync", marked: true, local: true, upstreamStatus: http.StatusOK, status: http.StatusOK},
		{name: "manifest exists only locally", endpoint: "manifests", mode: "sync", marked: true, local: true, upstreamStatus: http.StatusNotFound, status: http.StatusNotFound},
		{name: "exists only locally", mode: "sync", marked: true, local: true, upstreamStatus: http.StatusNotFound, status: http.StatusNotFound},
		{name: "upstream fails", mode: "sync", marked: true, local: true, upstreamStatus: http.StatusServiceUnavailable, status: http.StatusBadGateway},
		{name: "Spegel deadline expires", mode: "sync", marked: true, local: true, upstreamStatus: http.StatusGatewayTimeout, status: http.StatusGatewayTimeout},
		{name: "client cancels", mode: "sync", marked: true, local: true, upstreamStatus: http.StatusServiceUnavailable, status: statusClientClosedRequest, cancelRequest: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mem := oci.NewMemory()
			endpoint := tc.endpoint
			if endpoint == "" {
				endpoint = "blobs"
			}
			mediaType := ocispec.MediaTypeImageLayer
			if endpoint == "manifests" {
				mediaType = ocispec.MediaTypeImageIndex
			}
			require.NoError(t, mem.Write(ocispec.Descriptor{Digest: dgst, MediaType: mediaType}, data))
			reference := tc.reference
			if reference == "" {
				reference = dgst.String()
			} else {
				img, err := oci.NewImage("registry.fly.io", "example", reference, dgst)
				require.NoError(t, err)
				mem.AddImage(img)
			}
			method := tc.method
			if method == "" {
				method = http.MethodHead
			}
			path := "/v2/example/" + endpoint + "/" + reference
			upstreamCalls := 0
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				upstreamCalls++
				assert.Equal(t, "registry.fly.io", req.URL.Host)
				assert.Equal(t, path, req.URL.Path)
				assert.Empty(t, req.URL.RawQuery)
				user, password, ok := req.BasicAuth()
				assert.True(t, ok)
				assert.Equal(t, "flyio-registry", user)
				assert.Equal(t, "registry-password", password)
				assert.Empty(t, req.Header.Get(HeaderSpegelPreferUpstream))
				assert.Equal(t, ocispec.MediaTypeImageIndex, req.Header.Get("Accept"))
				if tc.cancelRequest {
					cancel()
					return nil, io.ErrUnexpectedEOF
				}
				if tc.upstreamStatus == http.StatusGatewayTimeout {
					<-req.Context().Done()
					return nil, req.Context().Err()
				}
				return &http.Response{
					Request: req, StatusCode: tc.upstreamStatus, Body: http.NoBody,
					Header: http.Header{"Content-Length": {"50"}},
				}, nil
			})
			reg, err := NewRegistry(mem, nil, WithUpstreamTransport(transport), WithPushConfig(PushConfig{
				Enabled: true, Upstream: !tc.localOnly, UpstreamMode: tc.mode, SyncTimeout: 500 * time.Millisecond,
				UpstreamHeaders:    map[string]string{"aUtHoRiZaTiOn": "legacy"},
				UpstreamRegistries: `[{"host":"registry.fly.io","username":"flyio-registry","password":"registry-password"}]`,
			}))
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(ctx, method, path+"?ns=registry.fly.io", nil)
			req.Header.Set("Authorization", "Bearer incoming")
			req.Header.Set("Accept", ocispec.MediaTypeImageIndex)
			if tc.marked {
				req.Header.Set(HeaderSpegelPreferUpstream, "true")
			}
			req = req.WithContext(context.WithValue(req.Context(), http.LocalAddrContextKey, &net.TCPAddr{IP: net.IPv6loopback, Port: 5000}))
			if tc.local {
				req.RemoteAddr = "[::1]:1234"
			}
			rec := httptest.NewRecorder()
			reg.Handler(logr.Discard()).ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
			switch tc.upstreamStatus {
			case 0:
				assert.Zero(t, upstreamCalls)
				assert.Empty(t, rec.Header().Get(HeaderSpegelCheckedUpstream))
				assert.Equal(t, strconv.Itoa(len(data)), rec.Header().Get("Content-Length"))
			case http.StatusOK, http.StatusNotFound:
				assert.Equal(t, 1, upstreamCalls)
				assert.Equal(t, "true", rec.Header().Get(HeaderSpegelCheckedUpstream))
				if tc.upstreamStatus == http.StatusOK {
					assert.Equal(t, "50", rec.Header().Get("Content-Length"))
				}
			default:
				assert.Equal(t, 1, upstreamCalls)
				assert.Empty(t, rec.Header().Get(HeaderSpegelCheckedUpstream))
			}
		})
	}
}

func TestUpstreamHeadBearerChallenge(t *testing.T) {
	t.Parallel()
	dist := oci.DistributionPath{
		Kind:      oci.DistributionKindBlob,
		Reference: oci.Reference{Repository: "example", Digest: digest.FromString("layer")},
	}
	var heads atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/token" {
			assert.Equal(t, "repository:example:pull", req.URL.Query().Get("scope"))
			assert.Equal(t, "registry", req.URL.Query().Get("service"))
			assert.Equal(t, "configured", req.Header.Get("X-Registry-Key"))
			_, err := io.WriteString(w, `{"token":"read-token"}`)
			assert.NoError(t, err)
			return
		}
		heads.Add(1)
		assert.Equal(t, http.MethodHead, req.Method)
		assert.Equal(t, "/v2/example/blobs/"+dist.Digest.String(), req.URL.Path)
		if req.Header.Get("Authorization") != "Bearer read-token" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="https://`+req.Host+`/token",service="registry"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	dist.Registry = server.Listener.Addr().String()
	reg, err := NewRegistry(nil, nil, WithUpstreamTransport(server.Client().Transport), WithPushConfig(PushConfig{
		Enabled:            true,
		Upstream:           true,
		UpstreamHeaders:    map[string]string{"X-Registry-Key": "configured"},
		UpstreamRegistries: `[{"host":"` + dist.Registry + `"}]`,
	}))
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodHead, "/", nil)
	resp, err := reg.upstreamHead(req, dist)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	assert.Equal(t, int32(2), heads.Load())
}

type syncTestRuntime struct {
	runtimeapi.UnimplementedRuntimeServiceServer
}

func (syncTestRuntime) Version(context.Context, *runtimeapi.VersionRequest) (*runtimeapi.VersionResponse, error) {
	return &runtimeapi.VersionResponse{RuntimeVersion: "1.7.29"}, nil
}

type syncTestImageStore struct {
	images.UnimplementedImagesServer
	created     chan string
	blockCreate <-chan struct{}
}

func (s syncTestImageStore) Create(ctx context.Context, req *images.CreateImageRequest) (*images.CreateImageResponse, error) {
	s.created <- req.Image.Name
	if req.Image.Name == "registry.fly.io/example:concurrent" {
		select {
		case <-s.blockCreate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &images.CreateImageResponse{Image: req.Image}, nil
}

type slowIngester struct {
	content.Ingester
	unavailableOnce bool
}

func (s *slowIngester) Writer(ctx context.Context, opts ...content.WriterOpt) (content.Writer, error) { //nolint:ireturn // Required by content.Ingester.
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(200 * time.Millisecond):
	}
	if s.unavailableOnce {
		s.unavailableOnce = false
		return nil, errdefs.ErrUnavailable
	}
	return s.Ingester.Writer(ctx, opts...)
}

func TestSlowWriterOpen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		unavailableOnce bool
	}{
		{"first open succeeds", false},
		{"slow first open is unavailable and slow retry succeeds", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cs, err := local.NewStore(t.TempDir())
			require.NoError(t, err)
			store := &slowIngester{Ingester: cs, unavailableOnce: tc.unavailableOnce}
			w, err := acquirePushWriter(t.Context(), store, 100*time.Millisecond, content.WithRef("slow-upload"))
			require.NoError(t, err)
			require.NoError(t, w.Close())
		})
	}
}

type uploadResponseRecorder struct {
	*httptest.ResponseRecorder
	body            *bytes.Reader
	unreadAtCreated int
}

func (r *uploadResponseRecorder) WriteHeader(code int) {
	if code == http.StatusCreated {
		r.unreadAtCreated = r.body.Len()
	}
	r.ResponseRecorder.WriteHeader(code)
}

func TestSyncPushCommits(t *testing.T) {
	t.Parallel()

	localContent, err := local.NewStore(t.TempDir())
	require.NoError(t, err)
	boltDB, err := bolt.Open(filepath.Join(t.TempDir(), "metadata.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, boltDB.Close()) })
	metadataDB := metadata.NewDB(boltDB, localContent, nil)
	require.NoError(t, metadataDB.Init(t.Context()))
	cs := metadataDB.ContentStore()
	sock := filepath.Join(t.TempDir(), "containerd.sock")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock)
	require.NoError(t, err)
	server := grpc.NewServer()
	unblockCreate := make(chan struct{})
	defer close(unblockCreate)
	imageStore := syncTestImageStore{created: make(chan string, 2), blockCreate: unblockCreate}
	contentapi.RegisterContentServer(server, contentserver.New(cs))
	images.RegisterImagesServer(server, imageStore)
	runtimeapi.RegisterRuntimeServiceServer(server, syncTestRuntime{})
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		assert.NoError(t, <-serveErr)
	})
	store, err := oci.NewContainerd(t.Context(), sock, "fly")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close()) })

	var blobUploads atomic.Int32
	var failCommit atomic.Bool
	var crossOriginUpload atomic.Bool
	var manifestCommits atomic.Int32
	router := routing.NewMemoryRouter(map[string][]netip.AddrPort{}, netip.AddrPort{})
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.Method {
		case http.MethodHead:
			if dgst, ok := strings.CutPrefix(req.URL.Path, "/v2/example/blobs/"); ok {
				_, advertised := router.Get(dgst)
				assert.True(t, advertised, "blob %s must be advertised before the upstream push starts", dgst)
			}
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPost:
			assert.Equal(t, "/v2/example/blobs/uploads/", req.URL.Path)
			location := "/v2/example/blobs/uploads/upstream"
			if crossOriginUpload.Load() {
				location = "https://registry2.fly.io" + location
			}
			w.Header().Set("Location", location)
			w.WriteHeader(http.StatusAccepted)
		case http.MethodPut:
			body, err := io.ReadAll(req.Body)
			if !assert.NoError(t, err) {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			dgst := digest.FromBytes(body).String()
			if strings.Contains(req.URL.Path, "/blobs/uploads/") {
				assert.Equal(t, dgst, req.URL.Query().Get("digest"))
				blobUploads.Add(1)
			} else {
				manifestCommits.Add(1)
			}
			if failCommit.Load() {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Docker-Content-Digest", dgst)
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(upstream.Close)

	canceledBlob := []byte("client cancels during upstream push")
	canceledDigest := digest.FromBytes(canceledBlob)
	canceledCtx, cancelPush := context.WithCancel(t.Context())
	defer cancelPush()
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		assert.Equal(t, "registry.fly.io", req.URL.Host)
		user, password, ok := req.BasicAuth()
		assert.True(t, ok)
		assert.Equal(t, "flyio-registry", user)
		assert.Equal(t, "registry-password", password)
		if req.Method == http.MethodHead && req.URL.Path == "/v2/example/blobs/"+canceledDigest.String() {
			cancelPush()
			return nil, req.Context().Err()
		}
		req = req.Clone(req.Context())
		req.URL.Host = upstream.Listener.Addr().String()
		return upstream.Client().Transport.RoundTrip(req)
	})
	reg, err := NewRegistry(store, router, WithUpstreamTransport(transport), WithPushConfig(PushConfig{
		Enabled: true, Upstream: true, UpstreamMode: "sync",
		UpstreamRegistries: `[{"host":"registry.fly.io","username":"flyio-registry","password":"registry-password"},{"host":"registry2.fly.io"}]`,
	}))
	require.NoError(t, err)
	handler := reg.Handler(logr.Discard())
	sendWithContext := func(ctx context.Context, method, path, mediaType string, body []byte) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, method, path, bytes.NewReader(body))
		req.Header.Set("Content-Type", mediaType)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	send := func(method, path, mediaType string, body []byte) *httptest.ResponseRecorder {
		t.Helper()
		return sendWithContext(t.Context(), method, path, mediaType, body)
	}

	blob := []byte("blob to upload")
	dgst := digest.FromBytes(blob).String()
	resp := send(http.MethodPost, "/v2/example/blobs/uploads/?ns=registry.fly.io&digest="+dgst, "", blob)
	require.Equal(t, http.StatusCreated, resp.Code, resp.Body.String())
	require.Equal(t, int32(1), blobUploads.Load())
	require.Equal(t, "/v2/example/blobs/"+dgst, resp.Header().Get("Location"))

	resp = send(http.MethodPost, "/v2/example/blobs/uploads/?ns=registry.fly.io", "", nil)
	require.Equal(t, http.StatusAccepted, resp.Code, resp.Body.String())
	other := []byte("another blob")
	location := resp.Header().Get("Location")
	require.Equal(t, "/v2/example/blobs/uploads/"+resp.Header().Get("Docker-Upload-UUID"), location)
	resp = send(http.MethodGet, location+"?ns=registry.fly.io", "", nil)
	require.Equal(t, http.StatusNoContent, resp.Code, resp.Body.String())
	commitURL, err := url.Parse(resp.Header().Get("Location"))
	require.NoError(t, err)
	require.Empty(t, commitURL.RawQuery)
	query := commitURL.Query()
	query.Set("digest", digest.FromBytes(other).String())
	query.Add("ns", "registry.fly.io")
	commitURL.RawQuery = query.Encode()
	// The upload-start RPC can return before containerd releases its writer.
	lockCtx, cancelLock := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelLock()
	lock, err := content.OpenWriter(namespaces.WithNamespace(lockCtx, "fly"), cs, content.WithRef(uploadRef(resp.Header().Get("Docker-Upload-UUID"))))
	require.NoError(t, err)
	busy := send(http.MethodPut, commitURL.String(), "", other)
	require.NoError(t, lock.Close())
	require.Equal(t, http.StatusServiceUnavailable, busy.Code, busy.Body.String())
	require.Equal(t, int32(1), blobUploads.Load())

	failCommit.Store(true)
	resp = send(http.MethodPut, commitURL.String(), "", other)
	require.Equal(t, http.StatusBadGateway, resp.Code, resp.Body.String())
	require.Equal(t, int32(2), blobUploads.Load())

	manifest := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"digest":"` + dgst + `"},"layers":[]}`)
	resp = send(http.MethodPut, "/v2/example/manifests/latest?ns=registry.fly.io", ocispec.MediaTypeImageManifest, manifest)
	require.Equal(t, http.StatusBadGateway, resp.Code, resp.Body.String())
	require.Empty(t, imageStore.created)

	failCommit.Store(false)
	// The previous attempt committed the blob locally. The retry can still
	// carry the final chunk and must consume it before acknowledging success.
	finalChunk := bytes.NewReader(other)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, commitURL.String(), finalChunk)
	ack := &uploadResponseRecorder{ResponseRecorder: httptest.NewRecorder(), body: finalChunk, unreadAtCreated: -1}
	handler.ServeHTTP(ack, req)
	require.Equal(t, http.StatusCreated, ack.Code, ack.Body.String())
	require.Zero(t, ack.unreadAtCreated, "bytes unread when Spegel wrote 201")
	require.Equal(t, int32(3), blobUploads.Load())

	manifestDigest := digest.FromBytes(manifest).String()
	resp = send(http.MethodPut, "/v2/example/manifests/"+manifestDigest+"?ns=registry.fly.io", ocispec.MediaTypeImageManifest, manifest)
	require.Equal(t, http.StatusCreated, resp.Code, resp.Body.String())
	require.Len(t, imageStore.created, 1)
	require.Equal(t, "registry.fly.io/example@"+manifestDigest, <-imageStore.created)

	index := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"` + manifestDigest + `"}]}`)
	_, release := reg.tryLockManifestPush("registry.fly.io/example:latest")
	require.NotNil(t, release)
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	resp = sendWithContext(ctx, http.MethodPut, "/v2/example/manifests/latest?ns=registry.fly.io", ocispec.MediaTypeImageIndex, index)
	require.Equal(t, http.StatusGatewayTimeout, resp.Code, resp.Body.String())
	require.Equal(t, int32(2), manifestCommits.Load())
	require.Empty(t, imageStore.created)

	release()
	resp = send(http.MethodPut, "/v2/example/manifests/latest?ns=registry.fly.io", ocispec.MediaTypeImageIndex, index)
	require.Equal(t, http.StatusCreated, resp.Code, resp.Body.String())
	require.Len(t, imageStore.created, 1)
	require.Equal(t, "registry.fly.io/example:latest", <-imageStore.created)
	// Hold the first request between its upstream PUT and local image creation.
	path := "/v2/example/manifests/concurrent?ns=registry.fly.io"
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- send(http.MethodPut, path, ocispec.MediaTypeImageIndex, index) }()
	select {
	case name := <-imageStore.created:
		require.Equal(t, "registry.fly.io/example:concurrent", name)
	case <-time.After(5 * time.Second):
		t.Fatal("first PUT did not reach the image store")
	}
	before := manifestCommits.Load()
	waitCtx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer stop()
	resp = sendWithContext(waitCtx, http.MethodPut, path, ocispec.MediaTypeImageManifest, manifest)
	require.Equal(t, http.StatusGatewayTimeout, resp.Code)
	require.Equal(t, before, manifestCommits.Load())

	resp = send(http.MethodPut, "/v2/example/manifests/independent?ns=registry.fly.io", ocispec.MediaTypeImageManifest, manifest)
	require.Equal(t, http.StatusCreated, resp.Code)
	unblockCreate <- struct{}{}
	require.Equal(t, http.StatusCreated, (<-first).Code)

	// Seed the digest in a different namespace, then start a partial upload
	// before the final PUT supplies that digest to containerd.
	sharedBlob := []byte("blob already stored in another namespace")
	sharedDigest := digest.FromBytes(sharedBlob)
	seedCtx := namespaces.WithNamespace(t.Context(), "other")
	require.NoError(t, content.WriteBlob(seedCtx, cs, "seed", bytes.NewReader(sharedBlob), ocispec.Descriptor{
		Digest: sharedDigest, Size: int64(len(sharedBlob)),
	}))
	resp = send(http.MethodPost, "/v2/example/blobs/uploads/?ns=registry.fly.io", "", nil)
	require.Equal(t, http.StatusAccepted, resp.Code, resp.Body.String())
	location = resp.Header().Get("Location")
	require.Equal(t, "/v2/example/blobs/uploads/"+resp.Header().Get("Docker-Upload-UUID"), location)
	location += "?ns=registry.fly.io"
	half := len(sharedBlob) / 2
	resp = send(http.MethodPatch, location, "", sharedBlob[:half])
	require.Equal(t, http.StatusAccepted, resp.Code, resp.Body.String())

	finalChunk = bytes.NewReader(sharedBlob[half:])
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPut, location+"&digest="+sharedDigest.String(), finalChunk)
	ack = &uploadResponseRecorder{ResponseRecorder: httptest.NewRecorder(), body: finalChunk, unreadAtCreated: -1}
	handler.ServeHTTP(ack, req)
	require.Equal(t, http.StatusCreated, ack.Code, ack.Body.String())
	require.Zero(t, ack.unreadAtCreated, "shared blob bytes unread when Spegel wrote 201")
	require.Equal(t, int32(4), blobUploads.Load())

	resp = sendWithContext(canceledCtx, http.MethodPost, "/v2/example/blobs/uploads/?ns=registry.fly.io&digest="+canceledDigest.String(), "", canceledBlob)
	require.Equal(t, statusClientClosedRequest, resp.Code, resp.Body.String())
	_, advertised := router.Get(canceledDigest.String())
	require.True(t, advertised)

	crossOriginUpload.Store(true)
	crossOriginBlob := []byte("blob with an upload URL on another registry")
	resp = send(http.MethodPost, "/v2/example/blobs/uploads/?ns=registry.fly.io&digest="+digest.FromBytes(crossOriginBlob).String(), "", crossOriginBlob)
	require.Equal(t, http.StatusBadGateway, resp.Code, resp.Body.String())
	require.Equal(t, int32(4), blobUploads.Load())
}
