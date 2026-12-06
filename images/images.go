// Package images copies and checks container images in registries. It
// implements core's ImageSyncer and ImageChecker with go-containerregistry, so
// no docker daemon or other binary is needed. Credentials come from the
// standard docker config (the default keychain).
package images

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/google/go-containerregistry/pkg/crane"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
)

// Registry talks to image registries.
type Registry struct {
	platform *v1.Platform
	extra    []crane.Option
}

// Option configures a Registry.
type Option func(*Registry) error

// WithPlatform restricts Sync to one platform such as "linux/arm64": only that
// image is copied, and the destination becomes a single-platform image rather
// than a multi-platform index. Without it Sync copies the whole index, which is
// always correct but can be several hundred megabytes for popular images.
func WithPlatform(platform string) Option {
	return func(r *Registry) error {
		p, err := v1.ParsePlatform(platform)
		if err != nil {
			return fmt.Errorf("invalid platform %q: %w", platform, err)
		}
		r.platform = p
		return nil
	}
}

// WithCraneOptions passes extra options (transport, keychain, insecure access)
// to the underlying registry client.
func WithCraneOptions(opts ...crane.Option) Option {
	return func(r *Registry) error { r.extra = append(r.extra, opts...); return nil }
}

// New returns a Registry.
func New(opts ...Option) (*Registry, error) {
	r := &Registry{}
	for _, o := range opts {
		if err := o(r); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (r *Registry) options(ctx context.Context) []crane.Option {
	opts := append([]crane.Option{crane.WithContext(ctx)}, r.extra...)
	if r.platform != nil {
		opts = append(opts, crane.WithPlatform(r.platform))
	}
	return opts
}

func isNotFound(err error) bool {
	var te *transport.Error
	return errors.As(err, &te) && te.StatusCode == http.StatusNotFound
}

// Exists reports whether ref resolves in its registry. A reference that is
// definitely absent is (false, nil); anything that prevents an answer, such as
// a network or authentication failure, is an error.
func (r *Registry) Exists(ctx context.Context, ref string) (bool, error) {
	if _, err := crane.Head(ref, r.options(ctx)...); err != nil {
		if isNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("checking %s: %w", ref, err)
	}
	return true, nil
}

// Sync makes dst identical to src and reports whether it transferred anything.
// If dst already holds exactly what src resolves to, nothing is copied.
func (r *Registry) Sync(ctx context.Context, src, dst string) (copied bool, err error) {
	opts := r.options(ctx)

	// What would dst hold after a copy? With a platform restriction that is the
	// platform's image manifest; otherwise it is src's own digest.
	var want string
	var img v1.Image
	if r.platform != nil {
		if img, err = crane.Pull(src, opts...); err != nil {
			return false, fmt.Errorf("reading %s: %w", src, err)
		}
		d, err := img.Digest()
		if err != nil {
			return false, fmt.Errorf("reading %s: %w", src, err)
		}
		want = d.String()
	} else if want, err = crane.Digest(src, opts...); err != nil {
		return false, fmt.Errorf("reading %s: %w", src, err)
	}

	have, err := crane.Digest(dst, opts...)
	switch {
	case err == nil && have == want:
		return false, nil
	case err != nil && !isNotFound(err):
		return false, fmt.Errorf("checking %s: %w", dst, err)
	}

	if img != nil {
		err = crane.Push(img, dst, opts...)
	} else {
		err = crane.Copy(src, dst, opts...)
	}
	if err != nil {
		return false, fmt.Errorf("copying %s to %s: %w", src, dst, err)
	}
	return true, nil
}
