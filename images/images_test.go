package images

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"

	"github.com/Olian04/foray/core"
)

var (
	_ core.ImageSyncer  = (*Registry)(nil)
	_ core.ImageChecker = (*Registry)(nil)
)

// host starts an in-memory registry and returns its host:port.
func host(t *testing.T) string {
	t.Helper()
	s := httptest.NewServer(registry.New())
	t.Cleanup(s.Close)
	return strings.TrimPrefix(s.URL, "http://")
}

func pushRandom(t *testing.T, ref string) v1.Hash {
	t.Helper()
	img, err := random.Image(256, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := crane.Push(img, ref); err != nil {
		t.Fatal(err)
	}
	d, _ := img.Digest()
	return d
}

func digestOf(t *testing.T, ref string) string {
	t.Helper()
	d, err := crane.Digest(ref)
	if err != nil {
		t.Fatalf("digest of %s: %v", ref, err)
	}
	return d
}

func newRegistry(t *testing.T, opts ...Option) *Registry {
	t.Helper()
	r, err := New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestExists(t *testing.T) {
	h := host(t)
	pushRandom(t, h+"/tools/py:1")
	r := newRegistry(t)
	ctx := context.Background()
	if ok, err := r.Exists(ctx, h+"/tools/py:1"); err != nil || !ok {
		t.Errorf("present image: %v %v", ok, err)
	}
	if ok, err := r.Exists(ctx, h+"/tools/py:nope"); err != nil || ok {
		t.Errorf("missing tag must be (false, nil): %v %v", ok, err)
	}
	if ok, err := r.Exists(ctx, h+"/nope/repo:1"); err != nil || ok {
		t.Errorf("missing repo must be (false, nil): %v %v", ok, err)
	}
}

func TestExistsDistinguishesAbsentFromUnreachable(t *testing.T) {
	s := httptest.NewServer(registry.New())
	h := strings.TrimPrefix(s.URL, "http://")
	s.Close() // nothing is listening any more
	ok, err := newRegistry(t).Exists(context.Background(), h+"/x:1")
	if ok || err == nil {
		t.Errorf("an unreachable registry is an error, not 'absent': %v %v", ok, err)
	}
	if _, err := newRegistry(t).Exists(context.Background(), "not a ref!!"); err == nil {
		t.Error("invalid reference")
	}
}

func TestSyncCopiesThenIsUpToDate(t *testing.T) {
	src, dst := host(t), host(t)
	want := pushRandom(t, src+"/library/python:3.12")
	r := newRegistry(t)
	ctx := context.Background()

	copied, err := r.Sync(ctx, src+"/library/python:3.12", dst+"/mirror/library/python:3.12")
	if err != nil || !copied {
		t.Fatalf("first sync: copied=%v err=%v", copied, err)
	}
	if got := digestOf(t, dst+"/mirror/library/python:3.12"); got != want.String() {
		t.Errorf("dst digest %s != src %s", got, want)
	}
	copied, err = r.Sync(ctx, src+"/library/python:3.12", dst+"/mirror/library/python:3.12")
	if err != nil || copied {
		t.Errorf("second sync must transfer nothing: copied=%v err=%v", copied, err)
	}

	// The source moves on: the destination must follow.
	next := pushRandom(t, src+"/library/python:3.12")
	copied, err = r.Sync(ctx, src+"/library/python:3.12", dst+"/mirror/library/python:3.12")
	if err != nil || !copied || digestOf(t, dst+"/mirror/library/python:3.12") != next.String() {
		t.Errorf("a changed source must be re-copied: copied=%v err=%v", copied, err)
	}
}

func multiArch(t *testing.T, ref string) (index v1.Hash, perPlatform map[string]v1.Hash) {
	t.Helper()
	idx := mutate.IndexMediaType(empty.Index, types.OCIImageIndex)
	perPlatform = map[string]v1.Hash{}
	for _, arch := range []string{"amd64", "arm64"} {
		img, err := random.Image(128, 1)
		if err != nil {
			t.Fatal(err)
		}
		idx = mutate.AppendManifests(idx, mutate.IndexAddendum{Add: img, Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: arch}}})
		perPlatform[arch], _ = img.Digest()
	}
	r, err := name.ParseReference(ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(r, idx); err != nil {
		t.Fatal(err)
	}
	index, _ = idx.Digest()
	return index, perPlatform
}

func TestSyncCopiesWholeIndexByDefault(t *testing.T) {
	src, dst := host(t), host(t)
	want, per := multiArch(t, src+"/lib/tool:1")
	copied, err := newRegistry(t).Sync(context.Background(), src+"/lib/tool:1", dst+"/m/lib/tool:1")
	if err != nil || !copied {
		t.Fatalf("copied=%v err=%v", copied, err)
	}
	if got := digestOf(t, dst+"/m/lib/tool:1"); got != want.String() {
		t.Errorf("the whole index must be copied: %s != %s", got, want)
	}
	for arch, d := range per {
		if _, err := crane.Manifest(dst + "/m/lib/tool@" + d.String()); err != nil {
			t.Errorf("platform %s was not copied: %v", arch, err)
		}
	}
}

func TestSyncWithPlatformCopiesOneImage(t *testing.T) {
	src, dst := host(t), host(t)
	_, per := multiArch(t, src+"/lib/tool:1")
	r := newRegistry(t, WithPlatform("linux/arm64"))
	ctx := context.Background()
	copied, err := r.Sync(ctx, src+"/lib/tool:1", dst+"/m/lib/tool:1")
	if err != nil || !copied {
		t.Fatalf("copied=%v err=%v", copied, err)
	}
	if got := digestOf(t, dst+"/m/lib/tool:1"); got != per["arm64"].String() {
		t.Errorf("dst must be the arm64 image: %s != %s", got, per["arm64"])
	}
	if copied, err := r.Sync(ctx, src+"/lib/tool:1", dst+"/m/lib/tool:1"); err != nil || copied {
		t.Errorf("a platform-restricted sync must also be idempotent: copied=%v err=%v", copied, err)
	}
	if _, err := New(WithPlatform("not/a/valid/platform/at/all")); err == nil {
		t.Error("invalid platform must be rejected at construction")
	}
}

func TestSyncErrors(t *testing.T) {
	src, dst := host(t), host(t)
	r := newRegistry(t)
	ctx := context.Background()
	if copied, err := r.Sync(ctx, src+"/missing:1", dst+"/m:1"); err == nil || copied || !strings.Contains(err.Error(), "reading") {
		t.Errorf("missing source: copied=%v err=%v", copied, err)
	}
	pushRandom(t, src+"/x:1")
	dead := httptest.NewServer(registry.New())
	deadHost := strings.TrimPrefix(dead.URL, "http://")
	dead.Close()
	if _, err := r.Sync(ctx, src+"/x:1", deadHost+"/m:1"); err == nil {
		t.Error("unreachable destination must be an error")
	}
	if _, err := newRegistry(t, WithPlatform("linux/amd64")).Sync(ctx, src+"/missing:1", dst+"/m:1"); err == nil {
		t.Error("missing source with platform")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.Sync(cctx, src+"/x:1", dst+"/m:1"); err == nil {
		t.Error("a cancelled context must stop the sync")
	}
}

func TestWithCraneOptions(t *testing.T) {
	r, err := New(WithCraneOptions(crane.Insecure))
	if err != nil || len(r.extra) != 1 {
		t.Fatalf("%v %v", r, err)
	}
}
