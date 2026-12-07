package k8s

import (
	"context"
	"fmt"
	"sync"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
)

var _ kube.Provider = (*Provider)(nil)

// Provider opens clusters from a kubeconfig. Clients are cached per context,
// so a fan-out to several namespaces of one cluster shares a connection.
type Provider struct {
	kubeconfig string
	opts       []Option
	newClient  func(*rest.Config) (kubernetes.Interface, error)

	mu      sync.Mutex
	clients map[string]kubernetes.Interface
}

// NewProvider returns a Provider. An empty kubeconfig path uses the standard
// loading rules ($KUBECONFIG, then ~/.kube/config).
func NewProvider(kubeconfig string, opts ...Option) *Provider {
	return &Provider{
		kubeconfig: kubeconfig,
		opts:       opts,
		clients:    map[string]kubernetes.Interface{},
		newClient: func(rc *rest.Config) (kubernetes.Interface, error) {
			return kubernetes.NewForConfig(rc)
		},
	}
}

// Cluster implements kube.Provider. It resolves the target's kubeconfig
// context but does not contact the cluster.
func (p *Provider) Cluster(_ context.Context, t config.Target) (kube.Cluster, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cs, ok := p.clients[t.Context]
	if !ok {
		rules := clientcmd.NewDefaultClientConfigLoadingRules()
		if p.kubeconfig != "" {
			rules.ExplicitPath = p.kubeconfig
		}
		cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: t.Context})
		rc, err := cc.ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("target %q: kubeconfig context %q: %w", t.Name, t.Context, err)
		}
		rc.UserAgent = "foray"
		cs, err = p.newClient(rc)
		if err != nil {
			return nil, fmt.Errorf("target %q: %w", t.Name, err)
		}
		p.clients[t.Context] = cs
	}
	return New(cs, t.Namespace, p.opts...), nil
}
