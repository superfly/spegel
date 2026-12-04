package registry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/leases"
	"github.com/containerd/containerd/v2/pkg/labels"
	"github.com/containerd/errdefs"
	"github.com/go-logr/logr"
	"github.com/google/uuid"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/spegel-org/spegel/pkg/httpx"
	"github.com/spegel-org/spegel/pkg/oci"
)

type PushConfig struct {
	UpstreamHeaders    map[string]string `arg:"--push-upstream-headers,env:PUSH_UPSTREAM_HEADERS" help:"HTTP header overrides for upstream requests. Authorization is ignored."`
	UpstreamRegistries string            `arg:"--push-upstream-registries,env:PUSH_UPSTREAM_REGISTRIES" help:"JSON array of upstream registry entries with host, username, and password."`
	UpstreamMode       string            `arg:"--push-upstream-mode,env:PUSH_UPSTREAM_MODE" default:"sync" help:"Upstream push mode (sync)."`
	LeaseDuration      time.Duration     `arg:"--push-lease-duration,env:PUSH_LEASE_DURATION" default:"10m" help:"Temporary lease duration for pushed images."`
	SyncTimeout        time.Duration     `arg:"--push-upstream-sync-timeout,env:PUSH_UPSTREAM_SYNC_TIMEOUT" default:"590s" help:"Total deadline for each synchronous upload commit or upstream digest check."`
	Enabled            bool              `arg:"--push,env:PUSH" default:"false" help:"When true handles push endpoints by writing to the Containerd content and image store."`
	Upstream           bool              `arg:"--push-upstream,env:PUSH_UPSTREAM" default:"false" help:"When true pushes uploaded images to the upstream registry."`
}

type upstreamPushMode string

const (
	upstreamPushDisabled upstreamPushMode = "disabled"
	upstreamPushSync     upstreamPushMode = "sync"
)

func (c PushConfig) mode() upstreamPushMode {
	if !c.Enabled || !c.Upstream {
		return upstreamPushDisabled
	}
	return upstreamPushSync
}

// Add a temporary lease to newly created content and images.
func (r *Registry) withLease(ctx context.Context) (context.Context, error) {
	if r.push.LeaseDuration == 0 {
		return ctx, nil
	}
	cdc, err := r.getContainerdClient()
	if err != nil {
		return nil, err
	}
	lease := cdc.LeasesService()

	l, err := lease.Create(ctx, leases.WithRandomID(), leases.WithExpiration(r.push.LeaseDuration))
	if err != nil {
		return nil, fmt.Errorf("failed to create lease: %w", err)
	}
	return leases.WithLease(ctx, l.ID), nil
}

// createSessionLease creates a lease keyed off the upload session and returns
// a leased ctx.
func (r *Registry) createSessionLease(ctx context.Context, session string, dist oci.DistributionPath) (context.Context, error) {
	if r.push.LeaseDuration == 0 {
		return ctx, nil
	}
	cdc, err := r.getContainerdClient()
	if err != nil {
		return nil, err
	}
	id := uploadLeaseID(session)
	_, err = cdc.LeasesService().Create(ctx,
		leases.WithID(id),
		leases.WithExpiration(r.push.LeaseDuration),
		leases.WithLabels(map[string]string{
			"spegel.org/upload-registry": dist.Registry,
			"spegel.org/upload-name":     dist.Repository,
		}))
	if err != nil {
		return nil, fmt.Errorf("failed to create session lease: %w", err)
	}
	return leases.WithLease(ctx, id), nil
}

// withSessionLease attaches an existing session lease to ctx when leasing is enabled.
func (r *Registry) withSessionLease(ctx context.Context, session string) context.Context {
	if r.push.LeaseDuration == 0 {
		return ctx
	}
	return leases.WithLease(ctx, uploadLeaseID(session))
}

// deleteSessionLease removes the lease for this session. Used on failure paths
// to trigger lease-driven ingest GC immediately instead of waiting for expiry.
func (r *Registry) deleteSessionLease(reqCtx context.Context, session string) {
	if r.push.LeaseDuration == 0 {
		return
	}
	log := logr.FromContextOrDiscard(reqCtx)
	cdc, err := r.getContainerdClient()
	if err != nil {
		log.Error(err, "failed to get containerd client for lease delete")
		return
	}
	// Use background context so cleanup runs when the request was cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cdc.LeasesService().Delete(ctx, leases.Lease{ID: uploadLeaseID(session)}); err != nil && !errdefs.IsNotFound(err) {
		log.Error(err, "failed to delete session lease", "session", session)
	}
}

func uploadRef(id string) string {
	return ("spegel-upload:") + id
}

func uploadLeaseID(session string) string {
	return "spegel-upload-" + session
}

func withSource(dist oci.DistributionPath) content.Opt {
	return content.WithLabels(map[string]string{labels.LabelDistributionSource + "." + dist.Registry: dist.Repository})
}

func uploadStatus(rw httpx.ResponseWriter, dist oci.DistributionPath, offset int64) {
	location := url.URL{Path: "/v2/" + dist.Repository + "/blobs/uploads/" + dist.Session}
	if dist.Registry != "" {
		location.RawQuery = url.Values{"ns": {dist.Registry}}.Encode()
	}
	rw.Header().Set("Location", location.String())
	rw.Header().Set("Docker-Upload-UUID", dist.Session)
	rw.Header().Set("Range", "0-"+strconv.FormatInt(max(0, offset-1), 10))
	rw.Header().Set(httpx.HeaderContentLength, "0")
}

func created(rw httpx.ResponseWriter, dist oci.DistributionPath) {
	rw.Header().Set(oci.HeaderDockerDigest, dist.Digest.String())
	rw.Header().Set("Location", dist.URL().Path)
	rw.Header().Set(httpx.HeaderContentLength, "0")
	rw.WriteHeader(http.StatusCreated)
}

func (r *Registry) pushHandler(rw httpx.ResponseWriter, req *http.Request) {
	rw.SetAttrs(HandlerAttrKey, "push")

	if !r.push.Enabled {
		rw.WriteError(http.StatusMethodNotAllowed, oci.NewDistributionError(oci.ErrCodeUnsupported, "push endpoints disabled", nil))
		return
	}

	// Check basic authentication
	if r.username != "" || r.password != "" {
		username, password, _ := req.BasicAuth()
		if r.username != username || r.password != password {
			rw.WriteError(http.StatusUnauthorized, oci.NewDistributionError(oci.ErrCodeUnauthorized, "invalid credentials", nil))
			return
		}
	}

	// Parse out path components from request.
	dist, err := oci.ParseDistributionPath(req.URL)
	if err != nil {
		rw.WriteError(http.StatusNotFound, fmt.Errorf("could not parse path according to OCI distribution spec: %w", err))
		return
	}
	if r.push.mode() == upstreamPushSync && !r.checkUpstreamNamespace(rw, req, dist.Registry) {
		return
	}

	cdc, err := r.getContainerdClient()
	if err != nil {
		rw.WriteError(http.StatusMethodNotAllowed, oci.NewDistributionError(oci.ErrCodeUnsupported, err.Error(), nil))
		return
	}
	cs := cdc.ContentStore()

	if dist.Kind == oci.DistributionKindUpload {
		if req.Method == http.MethodPost && dist.Session == "" {
			if string(dist.Digest) == "" {
				r.handleBlobUploadStart(rw, req, dist, cs)
			} else {
				r.handleBlobUploadMonolithic(rw, req, dist, cs)
			}
			return
		}
		if dist.Session != "" {
			switch req.Method {
			case http.MethodPatch:
				r.handleBlobUploadChunk(rw, req, dist, cs)
				return
			case http.MethodPut:
				r.handleBlobUploadCommit(rw, req, dist, cs)
				return
			case http.MethodGet:
				r.handleBlobUploadGet(rw, req, dist, cs)
				return
			}
		}

	}

	if dist.Kind == oci.DistributionKindManifest && req.Method == http.MethodPut {
		r.handleManifestPut(rw, req, dist, cdc)
		return
	}

	rw.WriteError(http.StatusNotFound, oci.NewDistributionError(oci.ErrCodeUnsupported, "unsupported push endpoint", nil))
}

func (r *Registry) getContainerdClient() (*client.Client, error) {
	cd, ok := r.ociStore.(*oci.Containerd)
	if !ok {
		return nil, errors.New("push requires containerd store")
	}
	return cd.Client(), nil
}

func (r *Registry) handleBlobUploadMonolithic(rw httpx.ResponseWriter, req *http.Request, dist oci.DistributionPath, cs content.Store) {
	req, done := r.pushRequest(rw, req, "blob_commit")
	defer done()

	if err := dist.Digest.Validate(); err != nil {
		rw.WriteError(http.StatusBadRequest, oci.NewDistributionError(oci.ErrCodeDigestInvalid, "invalid digest", err.Error()))
		return
	}
	session := uuid.NewString()
	ctx, err := r.createSessionLease(req.Context(), session, dist)
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}
	success := false
	defer func() {
		if !success {
			r.deleteSessionLease(req.Context(), session)
		}
	}()

	w, err := cs.Writer(ctx, content.WithRef(uploadRef(session)))
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}
	defer w.Close()

	n, err := io.Copy(w, req.Body)
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}
	if err = w.Commit(ctx, n, dist.Digest, withSource(dist)); err != nil && !errdefs.IsAlreadyExists(err) {
		r.writePushError(req.Context(), rw, err)
		return
	}
	success = true
	r.finishBlobUpload(rw, req, dist, cs, true)
}

func (r *Registry) handleBlobUploadStart(rw httpx.ResponseWriter, req *http.Request, dist oci.DistributionPath, cs content.Store) {
	dist.Session = uuid.NewString()
	ctx, err := r.createSessionLease(req.Context(), dist.Session, dist)
	if err != nil {
		rw.WriteError(http.StatusInternalServerError, err)
		return
	}
	w, err := cs.Writer(ctx, content.WithRef(uploadRef(dist.Session)))
	if err != nil {
		r.deleteSessionLease(req.Context(), dist.Session)
		rw.WriteError(http.StatusInternalServerError, err)
		return
	}
	_ = w.Close()
	uploadStatus(rw, dist, 0)
	rw.WriteHeader(http.StatusAccepted)
}

func (r *Registry) handleBlobUploadChunk(rw httpx.ResponseWriter, req *http.Request, dist oci.DistributionPath, cs content.Store) {
	ctx := r.withSessionLease(req.Context(), dist.Session)

	w, err := acquirePushWriter(ctx, cs, writerRetryWindow, content.WithRef(uploadRef(dist.Session)))
	if errdefs.IsNotFound(err) {
		rw.WriteError(http.StatusNotFound, oci.NewDistributionError(oci.ErrCodeBlobUploadUnknown, "unknown upload session", nil))
		return
	}
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}
	defer w.Close()

	if _, err = io.Copy(w, req.Body); err != nil {
		rw.WriteError(http.StatusInternalServerError, err)
		return
	}

	status, err := w.Status()
	if err != nil {
		rw.WriteError(http.StatusInternalServerError, err)
		return
	}

	uploadStatus(rw, dist, status.Offset)
	rw.WriteHeader(http.StatusAccepted)
}

const writerRetryWindow = 5 * time.Second

var errWriterRetriesExhausted = errors.New("containerd content writer still unavailable")

// acquirePushWriter retries with backoff when containerd returns Unavailable.
// The first Unavailable starts the window for launching retries. Each open uses
// the request context so it can finish rehashing a partial upload.
func acquirePushWriter(ctx context.Context, cs content.Ingester, window time.Duration, opts ...content.WriterOpt) (content.Writer, error) { //nolint:ireturn // Preserve the containerd writer returned by the ingester.
	w, err := cs.Writer(ctx, opts...)
	if !errdefs.IsUnavailable(err) {
		return w, err
	}

	deadline := time.Now().Add(window)
	for delay := 16 * time.Millisecond; ; delay = min(2*delay, 500*time.Millisecond) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(min(delay, time.Until(deadline))):
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !time.Now().Before(deadline) {
			return nil, errWriterRetriesExhausted
		}
		w, err = cs.Writer(ctx, opts...)
		if !errdefs.IsUnavailable(err) {
			return w, err
		}
	}
}

func (r *Registry) handleBlobUploadCommit(rw httpx.ResponseWriter, req *http.Request, dist oci.DistributionPath, cs content.Store) {
	req, done := r.pushRequest(rw, req, "blob_commit")
	defer done()

	if err := dist.Digest.Validate(); err != nil {
		rw.WriteError(http.StatusBadRequest, oci.NewDistributionError(oci.ErrCodeDigestInvalid, "invalid digest", err.Error()))
		return
	}
	ctx := r.withSessionLease(req.Context(), dist.Session)
	keepLease := false
	defer func() {
		if !keepLease {
			r.deleteSessionLease(req.Context(), dist.Session)
		}
	}()

	desc := ocispec.Descriptor{Digest: dist.Digest}
	w, err := acquirePushWriter(ctx, cs, writerRetryWindow, content.WithRef(uploadRef(dist.Session)), content.WithDescriptor(desc))
	if err != nil && (ctx.Err() != nil || errors.Is(err, errWriterRetriesExhausted)) {
		// This request did not acquire the writer. Keep the session lease
		// in case a concurrent request is still using it.
		keepLease = true
		r.writePushError(req.Context(), rw, err)
		return
	}
	if errdefs.IsAlreadyExists(err) {
		// Another concurrent upload may have already provided this content digest.
		// containerd has attached the existing blob to our session lease, so keep
		// the lease alive.
		keepLease = true
		// The client may still be streaming its final chunk. Acknowledge it
		// only after consuming the body, even when the blob is already local.
		if _, err := io.Copy(io.Discard, req.Body); err != nil {
			r.writePushError(req.Context(), rw, err)
			return
		}
		r.finishBlobUpload(rw, req, dist, cs, false)
		return
	}
	if errdefs.IsNotFound(err) {
		rw.WriteError(http.StatusNotFound, oci.NewDistributionError(oci.ErrCodeBlobUploadUnknown, "unknown upload session", nil))
		return
	}
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}
	defer w.Close()

	status, err := w.Status()
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}
	size := status.Offset
	// Containerd can reopen the writer at the full blob size if another
	// namespace already has the digest. Drain the final chunk without appending.
	if status.Offset > 0 && w.Digest() == dist.Digest {
		_, err = io.Copy(io.Discard, req.Body)
	} else {
		var written int64
		written, err = io.Copy(w, req.Body)
		size += written
	}
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}

	if err = w.Commit(ctx, size, dist.Digest, withSource(dist)); err != nil && !errdefs.IsAlreadyExists(err) {
		r.writePushError(req.Context(), rw, err)
		return
	}
	keepLease = true
	r.finishBlobUpload(rw, req, dist, cs, true)
}

func (r *Registry) handleBlobUploadGet(rw httpx.ResponseWriter, req *http.Request, dist oci.DistributionPath, cs content.Store) {
	status, err := cs.Status(req.Context(), uploadRef(dist.Session))
	if err != nil && errdefs.IsNotFound(err) {
		rw.WriteError(http.StatusNotFound, oci.NewDistributionError(oci.ErrCodeBlobUploadUnknown, "unknown upload session", nil))
		return
	} else if err != nil {
		rw.WriteError(http.StatusInternalServerError, err)
		return
	}

	uploadStatus(rw, dist, status.Offset)
	rw.WriteHeader(http.StatusNoContent)
}

func writeManifestBlob(ctx context.Context, cs content.Store, dist oci.DistributionPath, body []byte, desc ocispec.Descriptor) error {
	w, err := acquirePushWriter(ctx, cs, writerRetryWindow, content.WithRef(dist.Reference.String()), content.WithDescriptor(desc))
	if errdefs.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer w.Close()
	return content.Copy(ctx, w, bytes.NewReader(body), desc.Size, desc.Digest, withSource(dist))
}

func (r *Registry) handleManifestPut(rw httpx.ResponseWriter, req *http.Request, dist oci.DistributionPath, client *client.Client) {
	req, done := r.pushRequest(rw, req, "manifest_put")
	defer done()

	body, err := io.ReadAll(req.Body)
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}
	mediaType := req.Header.Get(httpx.HeaderContentType)
	if mediaType == "" {
		mediaType, err = oci.FingerprintMediaType(bytes.NewReader(body))
		if err != nil {
			rw.WriteError(http.StatusBadRequest, oci.NewDistributionError(oci.ErrCodeManifestInvalid, "cannot determine manifest media type", err.Error()))
			return
		}
	}
	mediaType, _, err = mime.ParseMediaType(mediaType)
	if err != nil || (!images.IsManifestType(mediaType) && !images.IsIndexType(mediaType)) {
		rw.WriteError(http.StatusBadRequest, oci.NewDistributionError(oci.ErrCodeManifestInvalid, "unsupported manifest media type", nil))
		return
	}
	desc := ocispec.Descriptor{MediaType: mediaType, Digest: digest.FromBytes(body), Size: int64(len(body))}
	if dist.Digest != "" && dist.Digest != desc.Digest {
		rw.WriteError(http.StatusBadRequest, oci.NewDistributionError(oci.ErrCodeDigestInvalid, "manifest does not match requested digest", nil))
		return
	}

	ctx, err := r.withLease(req.Context())
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}

	cs := client.ContentStore()
	if err := writeManifestBlob(ctx, cs, dist, body, desc); err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}

	ref := dist.Reference.String()
	image := images.Image{Name: ref, Target: desc}
	if dist.Tag != "" {
		image.Labels = map[string]string{oci.LabelPushedImage: "true"}
	}
	if r.push.mode() == upstreamPushSync {
		release, err := r.lockManifestPush(ctx, ref)
		if err != nil {
			r.writeUpstreamError(req.Context(), rw, err)
			return
		}
		defer release()
		if err := r.pushDescriptor(ctx, dist, desc, cs, "manifest_put"); err != nil {
			r.writeUpstreamError(req.Context(), rw, err)
			return
		}
	}

	imageService := client.ImageService()
	_, err = imageService.Create(ctx, image)
	if err != nil && errdefs.IsAlreadyExists(err) {
		_, err = imageService.Update(ctx, image)
	}
	if err != nil {
		r.writePushError(req.Context(), rw, err)
		return
	}

	dist.Digest = desc.Digest
	created(rw, dist)

	if err = images.Dispatch(ctx, images.SetChildrenLabels(cs, images.ChildrenHandler(cs)), nil, desc); err != nil {
		logr.FromContextOrDiscard(ctx).Error(err, "failed to set image labels")
		return
	}
}

// Advertise committed blobs so peers can discover them before the manifest arrives.
func (r *Registry) advertise(ctx context.Context, dgst digest.Digest) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err := r.router.Advertise(ctx, []string{dgst.String()})
	if err != nil {
		logr.FromContextOrDiscard(ctx).Error(err, "failed to advertise content")
	}
}
