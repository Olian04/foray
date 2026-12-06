# foray

A client-side runner for short-lived scripts on Kubernetes. Write a script
locally, run it as a self-expiring Job on any cluster you already have access
to, and get logs, an exit code, and a result back. Nothing is installed on the
cluster, and nothing is left behind.

**Status:** v1 is implemented and tested, but **has not yet been run against a real
cluster**: the cluster adapter is verified only against client-go's fake clientset
(see [docs/DESIGN.md](docs/DESIGN.md#verification-status)). Try it on a throwaway
cluster first.

```
foray init   dev --create-namespace         # check access, create the namespace
foray run    check_pods.py --on dev,prod --param namespace=kube-system
foray run    check_pods.py --on prod --dry-run --server   # let the cluster validate it
foray ls --mine                             # what is running, from any machine
foray logs   <run-id> --on dev -f
foray gc                                    # remove runs that were never started
foray doctor                                # per-target access, caps and images
foray images sync --on prod                 # mirror runtime images for a target
```

A script carries a small YAML header in its own comment syntax
([examples/](examples/)):

```python
#!/usr/bin/env python3
# ---foray
# deadline: 5m
# params:
#   namespace: {default: default}
# permissions:
#   - apiGroups: [""]
#     resources: [pods]
#     verbs: [get, list]
# ---
```

How it works, in short:

- A **run** is one Kubernetes Job plus owned resources (code ConfigMap,
  Secret, RBAC). Kubernetes enforces the lease with `activeDeadlineSeconds`
  and `ttlSecondsAfterFinished`; ownerReferences cascade the cleanup.
- Names are generated, so runs never collide.
- The client is stateless: runs are found by `foray.olian.me/*` labels.
- Protected targets need confirmation, enforced in the core library, not the
  front-end.

## Layout

| Package | Role |
|---|---|
| `header` | parses the script header |
| `config` | client config: runtimes, targets, groups, image mirrors, lifetime caps |
| `plan` | builds a pure, serializable plan and the exact manifests |
| `core` | `Plan`, `Launch`, run management, setup checks; one event stream; no terminal I/O |
| `kube` | the narrow cluster contract (small role interfaces); `kube/kubetest` is an in-memory fake |
| `kube/k8s` | the client-go implementation of that contract |
| `images` | image copy and existence checks (go-containerregistry) |
| `cmd/foray` | the CLI front-end; a TUI and GUI can follow, consuming core's events |

## Develop

```
go test -race ./...
golangci-lint run ./...
go run ./cmd/foray plan examples/check_pods.py --on dev --config examples/config.yaml
```

Licensed under GPL-3.0; see [LICENSE](LICENSE).
