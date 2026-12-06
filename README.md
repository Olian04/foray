# foray

A client-side runner for short-lived scripts on Kubernetes. Write a script
locally, run it as a self-expiring Job on any cluster you already have access
to, and get logs, an exit code, and a result back. Nothing is installed on the
cluster, and nothing is left behind.

**Status:** design locked, v1 under construction. See [docs/DESIGN.md](docs/DESIGN.md).

```
foray run check_pods.py --on prod --param namespace=kube-system
```

How it works, in short:

- A **run** is one Kubernetes Job plus owned resources (code ConfigMap,
  Secret, RBAC). Kubernetes enforces the lease with `activeDeadlineSeconds`
  and `ttlSecondsAfterFinished`; ownerReferences cascade the cleanup.
- Names are generated, so runs never collide.
- The client is stateless: runs are found by `foray.olian.me/*` labels.
- A script carries a small YAML **header** in its own comment syntax.

Licensed under GPL-3.0; see [LICENSE](LICENSE).
