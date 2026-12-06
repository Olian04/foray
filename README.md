# foray

A client-side runner for short-lived scripts on Kubernetes. Write a script
locally, run it as a self-expiring Job on any cluster you already have access
to, and get logs, an exit code, and a result back. Nothing is installed on the
cluster, and nothing is left behind.

**Status:** early scaffold. Planning, manifest generation, the launch engine and
the CLI exist and are tested against an in-memory cluster. **There is no real
cluster adapter yet**, so `foray run` can only `--dry-run` today. See
[docs/DESIGN.md](docs/DESIGN.md) for the decisions and what is still open.

```
foray plan check_pods.py --on prod --param namespace=kube-system
foray run  check_pods.py --on dev,prod --dry-run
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
| `core` | `Plan`, `Launch`, event stream; no terminal I/O |
| `kube` | the narrow cluster interface; `kubetest` is an in-memory fake |
| `cmd/foray` | the CLI front-end; a TUI and GUI can follow, consuming core's events |

## Develop

```
go test -race ./...
go run ./cmd/foray plan examples/check_pods.py --on dev --config examples/config.yaml
```

Licensed under GPL-3.0; see [LICENSE](LICENSE).
