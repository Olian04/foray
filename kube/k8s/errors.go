package k8s

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/Olian04/foray/kube"
)

// apiError carries both a kube sentinel and the original API error, so callers
// can match either with errors.Is and errors.As.
type apiError struct {
	sentinel error
	cause    error
}

func (e *apiError) Error() string   { return e.cause.Error() }
func (e *apiError) Unwrap() []error { return []error{e.sentinel, e.cause} }

// mapErr translates well-known API errors to kube sentinels and returns every
// other error unchanged. A nil error stays nil.
func mapErr(err error) error {
	switch {
	case err == nil:
		return nil
	case apierrors.IsNotFound(err):
		return &apiError{kube.ErrNotFound, err}
	case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
		return &apiError{kube.ErrForbidden, err}
	case apierrors.IsAlreadyExists(err):
		return &apiError{kube.ErrAlreadyExists, err}
	}
	return err
}
