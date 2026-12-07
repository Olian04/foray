package k8s

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	"github.com/Olian04/foray/config"
)

const kubeconfigYAML = `
apiVersion: v1
kind: Config
current-context: one
clusters:
- name: c1
  cluster: {server: "https://127.0.0.1:1"}
- name: c2
  cluster: {server: "https://127.0.0.1:2"}
users:
- name: u
  user: {token: t}
contexts:
- name: one
  context: {cluster: c1, user: u}
- name: two
  context: {cluster: c2, user: u}
`

func writeKubeconfig(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(p, []byte(kubeconfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestProviderResolvesContextsWithoutContactingTheCluster(t *testing.T) {
	p := NewProvider(writeKubeconfig(t))
	built := map[string]int{}
	p.newClient = func(rc *rest.Config) (kubernetes.Interface, error) {
		built[rc.Host]++
		return fake.NewSimpleClientset(), nil
	}
	ctx := context.Background()
	for _, tgt := range []config.Target{
		{Name: "a", Context: "two", Namespace: "n1"},
		{Name: "b", Context: "two", Namespace: "n2"}, // same context: shares the client
		{Name: "c", Context: "one", Namespace: "n1"},
	} {
		cl, err := p.Cluster(ctx, tgt)
		if err != nil || cl == nil {
			t.Fatalf("%s: %v", tgt.Name, err)
		}
	}
	if built["https://127.0.0.1:2"] != 1 || built["https://127.0.0.1:1"] != 1 {
		t.Errorf("clients built per host: %v (want one per context)", built)
	}
}

func TestProviderUnknownContext(t *testing.T) {
	p := NewProvider(writeKubeconfig(t))
	_, err := p.Cluster(context.Background(), config.Target{Name: "ghost", Context: "nope", Namespace: "n"})
	if err == nil || !strings.Contains(err.Error(), `"nope"`) || !strings.Contains(err.Error(), "ghost") {
		t.Errorf("error should name the target and the context: %v", err)
	}
}

func TestProviderMissingKubeconfig(t *testing.T) {
	p := NewProvider(filepath.Join(t.TempDir(), "absent"))
	if _, err := p.Cluster(context.Background(), config.Target{Name: "x", Context: "one", Namespace: "n"}); err == nil {
		t.Error("expected an error for a missing kubeconfig")
	}
}

func TestProviderRealClientConstruction(t *testing.T) {
	// The default newClient must build a client from a valid context without
	// touching the network.
	p := NewProvider(writeKubeconfig(t), WithPollInterval(1))
	cl, err := p.Cluster(context.Background(), config.Target{Name: "x", Context: "one", Namespace: "n"})
	if err != nil || cl == nil {
		t.Fatalf("%v", err)
	}
}
