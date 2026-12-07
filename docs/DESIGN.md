# foray: client-side ephemeral script runner for Kubernetes

Status: v1 implemented (CLI, core, client-go adapter, image sync). Not yet verified against a real
cluster; see "As built" and "Open details".
Last updated 2026-12-06. Module: github.com/Olian04/foray. Name: **foray**. Label/annotation prefix: `foray.olian.me/`.

## Problem
Run small scripts (playbook, single query, short-lived endpoint) on any
cluster I have access to, without IaC, without name collisions, and without
leftover temporary resources.

## Naming
- Tool and CLI: `foray`. Go module path TBD.
- Kubernetes keys use the prefix `foray.olian.me/`, e.g. `foray.olian.me/run-id`,
  `foray.olian.me/launch-id`, `foray.olian.me/deployer`,
  plus `app.kubernetes.io/managed-by: foray`.
- Header opening delimiter carries the tool name (`---foray`).

## Glossary
- **Script**: local source file = header + code.
- **Header**: YAML comment block at the top of a script.
- **Runtime**: named interpreter environment (python, deno, ...). Resolved to
  an image per target by client config. Not part of the script.
- **Target**: kubeconfig context + namespace + policy (protected flag,
  registry mapping). One cluster may have several targets.
- **Run**: one execution of a script on one target. Root is a Kubernetes Job.
- **Launch**: one CLI invocation; produces one run per target; runs share a
  launch id.
- **Run resources**: objects owned by a run (code ConfigMap, Secret,
  ServiceAccount, Role, RoleBinding).
- **Output / Result / Status**: logs / termination message / exit code.
- **Lease**: deadline + TTL bounding a run's life.
- **Core / Front-end**: library / CLI (v1), TUI and GUI (v2).
- Capital-J "Job" = the Kubernetes object only. User-facing language says
  "run". Avoid "deploy" (nothing persists).

## Locked decisions
1. **Client-only.** No controller, CRD, or server component. Uses the user's
   kubeconfig and RBAC. Cluster audit logs record who ran what.
2. **Everything is a Job.** A run = one Job + owned run resources.
   Kubernetes enforces the lease: `activeDeadlineSeconds` (hung runs) and
   `ttlSecondsAfterFinished` (cleanup). Owned objects carry an
   `ownerReference` to the Job, so deletion cascades.
3. **Atomic create.** Create the Job `suspend: true` -> create owned objects
   -> unsuspend. Nothing runs until every object exists. **Known gap
   (found while implementing core):** a suspended Job has no lease. Its
   `activeDeadlineSeconds` starts only when it is unsuspended and its
   `ttlSecondsAfterFinished` only after it finishes, so a client that dies
   between creating the Job and unsuspending it leaves a suspended Job (and
   its owned objects, including the Secret if already created) that never
   expires. Launch deletes the Job on any error it can observe and says so
   loudly if that delete fails, but a crashed client cannot. Mitigation:
   a `foray gc` command that deletes foray Jobs still suspended after a short
   grace period (annotated with creation time), and `ls` flagging them.
   Built: `foray gc` and the `stale` state in `foray ls`. GC refuses a grace
   period under one minute so it cannot delete a launch still being assembled.
4. **Names are generated, never chosen** (`run-<id>`). No collisions.
5. **The cluster is the source of truth for live state.** Runs are found by
   labels (managed-by, run id, launch id, deployer). `ls` works anywhere. The
   client keeps a local *history* (decision 9) but nothing ever depends on it.
6. **Header**: language-specific comment syntax containing YAML, closed by an
   explicit end delimiter before the rest of the script. Script stays a
   valid file in its own language. Notebooks are a script format whose header
   lives in a designated first cell (details open).
7. **Permissions are optional.** Default: no ServiceAccount token, no Role.
   If the header declares permissions, create a per-run ServiceAccount, Role
   and RoleBinding (owned). Created with the user's credentials, so Kubernetes
   escalation prevention caps the script at the user's own permissions.
8. **v1 results**: logs, exit code, termination message (4 KiB cap). File and
   notebook-output return deferred (opt-in "hold pod for copy-out" later).
9. **Namespaces**: shared scratch namespace per target (default);
   namespace-per-run opt-in (`--isolated`), needed for cluster-scoped owned
   objects and recommended for secret-heavy runs.
10. **Pod defaults**: restricted-profile compliant (non-root, no privilege
    escalation, drop all caps, seccomp RuntimeDefault, read-only root fs with
    writable tmp).
11. **Fan-out**: `--on` takes multiple targets, runs in parallel, per-target
    prefixed output and a summary table. Targets flagged `protected` require
    confirmation. `--dry-run` = server-side dry-run, prints manifests.
12. **Secrets**: header names local env vars/files; client creates an owned
    per-run Secret, deletes it on completion (ownerRef + TTL as backstop).
    Runs using secrets set `backoffLimit: 0`. Values never appear in logs,
    manifest dumps, or the code ConfigMap.
13. **Architecture**: Go + client-go, single binary. Two layers: core library
    emitting a stream of run events (created, started, log line, finished,
    failed); front-ends only consume that stream. v1 front-end = CLI.
14. **Out of scope**: composition between scripts, persistent endpoints,
    interactive remote kernels.

9. **Local run history (decided 2026-12-07).** A Job's result dies with its
   lease (default ttl 1h), so the client keeps a SQLite file of past runs:
   metadata, outcome, the script source (snapshot) and the full log. Rules that
   keep it from becoming a second source of truth:
   - It only remembers. Live state (`ls`, `watch`, `rm`, `gc`) always comes from
     the cluster; nothing in launch, cancel or gc reads the history.
   - It is a sink on the event stream: core defines `Recorder`/`History`/`Store`
     and calls the recorder with the events it already emits; the `store`
     package implements it. Core and the adapter never import SQLite.
   - Best effort: a recorder error never fails a run; the first one per launch
     is shown as a warning. Deleting the file loses history and nothing else.
   - Secrets: values are never in a plan, so never recorded. Script source and
     logs are stored in plain text (the tool is for authorized developers on
     secure machines), so a script that prints a secret has recorded it. The
     file is 0600 in a 0700 directory. A per-run log cap (10 MiB) and retention
     (30d) bound its size; both are configurable, and history can be disabled.
   - Per-machine: runs launched elsewhere are not in this history.
   - Default path `$XDG_STATE_HOME/foray/history.db`. SQLite via
     `modernc.org/sqlite` (pure Go, no CGO).

## Images (decided: A + B)
Kubernetes has no API to load an image onto a cluster; nodes pull images
themselves. Options:
- A. Per-target mapping runtime -> image reference in client config; nodes pull
  from a registry/mirror they can reach. (base)
- B. `images sync`: client pulls from public source and pushes to a registry
  the target can reach (go-containerregistry). For air-gapped targets. (optional)
- C. Node-level import via privileged DaemonSet. Rejected: conflicts with
  decision 10, needs node privilege.

## Name check, decided: foray (GitHub + pkg.go.dev, name-matching only, 2026-12-06)
- errand: taken in our niche. lydakis/errand (Go, "personal job runner",
  active), plus nuvrel/errand, dionysius/errand on pkg.go.dev. Rejected.
- sortie: sortie-ai/sortie (Go, 237 stars, active), Sal-ami/sortie (Rust,
  deploys binaries over SSH). Rejected.
- lob: no CLI collision, but heavy noise (Lob API company and Go SDK, LOB =
  large object, git-lob). Weak.
- foray: no relevant hits on pkg.go.dev; GitHub hits unrelated and tiny. Leading.
- jaunt: no Go tool collision; small jauntsh/jaunt (TS, moves machines) is
  adjacent. Runner-up.
- hurl (19k stars) and fling (generic, small Go pkgs) rejected.
Not checked: npm, crates, Homebrew, trademarks, domains.

## Header schema (v1)
Parsed from the leading comment block of a script. Comment prefix is per
language (`#`, `//`, `--`), stripped before YAML parsing. An optional shebang
may come first. The block opens with `<comment> ---foray` and closes with
`<comment> ---`. All fields optional.

| Field | Default | Notes |
|---|---|---|
| `runtime` | inferred from file suffix | Name resolved by client config to an image per target. Error if suffix is unknown or ambiguous (e.g. `.ts`); then it must be set explicitly. |
| `deadline` | `10m` | `activeDeadlineSeconds`. |
| `ttl` | `1h` | `ttlSecondsAfterFinished`; how long output stays readable after the run ends. |
| `resources` | small requests/limits | CPU and memory. |
| `secrets` | none | Env var name -> local source (`env:NAME`, `file:path`). |
| `permissions` | none (no token mounted) | List of RBAC PolicyRules. Creates owned ServiceAccount, Role, RoleBinding. |
| `params` | none | Declared parameters with defaults; set via CLI `--param k=v`. |

Rules:
- **Lifetime cap:** deadline + ttl must not exceed 7d (default max), so nothing
  lives forever. Per-target config may lower it. Exceeding it is an error, not
  a silent clamp. Caveat: this is a client-side guardrail, not enforcement; a
  modified client bypasses it. Hard enforcement would need cluster policy
  (e.g. ValidatingAdmissionPolicy requiring TTL fields on foray Jobs).
- Params come from the CLI in v1 (other front-ends may collect them their own
  way). No free-form argv passthrough in v1.
- No per-target header differences. One script, one header; differences come
  from per-target params.
- No `mutates`/read-only flag: not verifiable or enforceable, so not added.
- `permissions` shown in full in the confirmation prompt, not only `--dry-run`.

Injected into every run (proposed): `FORAY_RUN_ID`, `FORAY_LAUNCH_ID`,
`FORAY_TARGET`, `FORAY_PARAM_<NAME>`, and the result path (the Job's
termination-message file; verify it is writable under the read-only-root pod
defaults before locking).

Runtime inference defaults (overridable in config): `.py` python, `.sh` bash,
`.js` node, `.ts` ambiguous (require explicit), others error.

### Examples
check_pods.py (runtime inferred):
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
import os
ns = os.environ["FORAY_PARAM_NAMESPACE"]
...
```
ping.sh (secret, no cluster access):
```bash
#!/bin/bash
# ---foray
# secrets:
#   API_TOKEN: env:MY_API_TOKEN
# ---
curl -sf -H "Authorization: Bearer $API_TOKEN" https://example.com/health
```
report.ts (ambiguous suffix, explicit runtime, `//` comments):
```ts
// ---foray
// runtime: deno
// ttl: 30m
// ---
```

## Client config schema (v1, proposed)
File: `$XDG_CONFIG_HOME/foray/config.yaml` (default `~/.config/foray/config.yaml`).
Contains no secrets. Kubeconfig is loaded with the standard rules unless
`kubeconfig:` is set.

```yaml
version: 1
max_lifetime: 7d              # may be lowered, never raised above 7d (built-in ceiling)

runtimes:                     # how to run a script; images are NOT part of scripts
  python:
    suffixes: [.py]
    image: docker.io/library/python:3.12-slim
    command: [python3, "{script}"]
  bash:
    suffixes: [.sh]
    image: docker.io/library/bash:5
    command: [bash, "{script}"]
  deno:
    suffixes: []              # ambiguous .ts, so scripts must name it explicitly
    image: docker.io/denoland/deno:2.5.0
    command: [deno, run, "{script}"]

targets:
  dev:
    context: kind-dev         # kubeconfig context
    namespace: foray          # shared scratch namespace
  prod-east:
    context: gke_acme_prod_east
    namespace: foray
    protected: true           # confirmation required
    max_lifetime: 24h         # per-target lower cap
    registry: registry.acme.example/mirror   # optional image mirror
    images:                   # optional explicit per-runtime override
      python: registry.acme.example/tools/python:3.12

groups:                       # fan-out shorthand: foray run x.py --on prod
  prod: [prod-east, prod-west]
```

Resolution rules:
- **Image** for (target, runtime): `targets.<t>.images.<runtime>` if set; else
  the runtime image rewritten onto `targets.<t>.registry` (original path kept:
  `docker.io/library/python:3.12-slim` -> `<registry>/library/python:3.12-slim`)
  if a registry is set; else the runtime image unchanged. `images sync` copies
  exactly the references this rule produces.
- **Lifetime cap** for a target = min(target.max_lifetime, global max_lifetime,
  7d). Applies to deadline + ttl combined.
- **Suffix -> runtime**: from `runtimes.*.suffixes`; a suffix claimed by zero or
  more than one runtime is an error unless the header sets `runtime`.
- **`--on`** accepts target names and group names, comma-separated; groups
  expand to their targets; duplicates collapse.
- **Protected targets**: interactive launches require typing the target name;
  non-interactive launches require explicit `--yes`. The confirmation shows
  image, lifetime, secrets names (not values), and full RBAC rules.

Validation (at load): unique target names; contexts exist in kubeconfig;
groups reference known targets; every referenced runtime exists; lifetimes
parse and respect the ceiling.

Setup commands (proposed): `foray init <target>` verifies the namespace exists
(offers to create it if permitted) and that the user can create Jobs,
ConfigMaps, and Secrets there; `foray doctor` reports per-target access,
image reachability, and cap settings.

## Core API and events (v1, proposed)
Rules for the core library: no terminal I/O, no prompts, no `os.Exit`, no
printing. Front-ends import core; core never imports a front-end. The cluster
client and image-registry client are injected interfaces so core is testable
with fakes and no cluster. Suggested packages: `config`, `header`, `plan`,
`kube` (adapter), `core` (public facade); `cmd/foray` is the CLI.

### Flow: Plan -> (front-end confirms) -> Launch -> events
```go
cfg, _ := config.Load(path)
c, _ := core.New(cfg, core.WithKube(...), core.WithRegistry(...))

plan, err := c.Plan(ctx, core.LaunchRequest{
    ScriptPath: "check_pods.py",
    Targets:    []string{"prod"},          // names or groups
    Params:     map[string]string{"namespace": "kube-system"},
})                                          // reads files/config only; no cluster writes
launch, err := c.Launch(ctx, plan, core.LaunchOptions{
    Confirmed:   []string{"prod-east", "prod-west"}, // required for protected targets
    MaxParallel: 8,
})
for ev := range launch.Events() { ... }     // closed when the launch ends
res := launch.Result()                      // per-run final statuses
```
- **Plan** is a pure, JSON-serializable value: per target the resolved runtime
  and image, effective lifetime, script hash, generated manifests (Job,
  ConfigMap, RBAC), secret *names and sources* (never values), warnings,
  and `RequiresConfirmation`. The front-end renders it for the prompt, for
  `--dry-run`, or for a GUI. Missing local secret sources and cap violations
  are `PlanError`s before anything touches a cluster. Optional server-side
  dry-run is `c.Plan(..., core.WithServerDryRun())`.
- **Safety lives in core:** `Launch` refuses a plan containing protected
  targets not listed in `Confirmed`. A front-end cannot forget the check.
- Secret values are read only inside `Launch`.

### Other operations (as built)
```go
c.List(ctx, core.Filter{Targets, LaunchID, RunID, Mine}) // ListResult{Runs, Errors []TargetError}
c.Watch(ctx, ref) (<-chan Event, error)   // reattach: rebuilds events from cluster state
c.Logs(ctx, ref, core.LogOptions{Follow, Since}) (io.ReadCloser, error)
c.Cancel(ctx, ref) error                  // deletes the Job; owned resources cascade
c.GC(ctx, core.GCOptions{Targets, Grace, DryRun})
c.Init(ctx, target, core.InitOptions{CreateNamespace})   // InitReport
c.Doctor(ctx, targets) ([]DoctorReport, error)
c.Validate(ctx, plan) error               // server-side dry run; *ValidationError
c.SyncImages(ctx, core.SyncRequest{Targets, Progress}) ([]SyncResult, error)
```
`RunRef` = {Target, RunID}. Multi-target operations (`List`, `GC`, `Doctor`)
report an unreachable target as a `TargetError` instead of failing the call.
`Validate` is separate from `Plan` because Plan never touches a cluster.

### Event envelope
```go
type Event struct {
    Time     time.Time
    LaunchID string
    RunID    string
    Target   string
    Seq      uint64     // per run, ordering and dedup on reattach
    Kind     Kind
    // payload by Kind
}
```
| Kind | Payload |
|---|---|
| `run.created` | Job created (suspended), run resources created |
| `run.started` | Job unsuspended |
| `run.progress` | Pod phase and reason, e.g. `ImagePullBackOff`, `Unschedulable` |
| `run.log` | stream (stdout/stderr), line, timestamp |
| `run.finished` | **terminal**: Phase = `succeeded` \| `failed` (non-zero exit) \| `deadline_exceeded` \| `cancelled` \| `error` (could not launch or lost the cluster); ExitCode; Result (termination message); Reason |
| `run.cleanup` | what was deleted (e.g. the Secret) |
| `run.warning` | non-fatal, e.g. failed to delete a Secret (TTL is the backstop; names the object) |
| `launch.finished` | summary across runs |

Semantics:
- **Events are derived from cluster state, not stored.** The client keeps no
  state, so `Watch` can reconstruct a stream for any run from any machine.
- **Observation is separate from lifetime.** Cancelling the context stops
  watching only. `Cancel(ref)` ends the run.
- **Partial failure:** runs are independent; one failing does not stop the
  others (no fail-fast in v1). `launch.finished` and `Result()` carry the
  per-run outcomes; front-ends map them to exit codes (CLI: 0 only if all
  succeeded).
- **Backpressure:** the event channel is bounded; log delivery blocks rather
  than drops.
- Image-pull and scheduling problems must surface as `run.progress`, since
  they are the most common failures and otherwise look like hangs.

### CLI behavior on interrupt (proposed)
Ctrl-C during a launch cancels its runs (calls `Cancel`), since leaving
nothing behind is the product's promise. `--detach` leaves runs running; they
are then bounded by their lease and can be reattached with `foray watch`.

## As built (differences from the plan above, and contracts)
- **Packages:** `duration`, `header`, `config`, `plan`, `core`, `kube` (contract),
  `kube/k8s` (client-go), `kube/kubetest` (fake), `images`, `store` (history),
  `cmd/foray`.
- **History contract.** `core.Recorder` (write: `RecordLaunch`, `RecordEvent`),
  `core.History` (read: `Runs`, `Run`, `Logs`, `Script`), `core.Store` = both,
  attached with `core.WithStore`. Recording happens in the runner's `emit`, with
  a context that outlives cancellation so a cancelled run's outcome is kept. The
  script source is taken from the plan's ConfigMap, so it is exactly what ran.
  The store buffers log lines (128 lines or 1s) and writes them in a transaction;
  a hard kill can lose the last second of a log. A run whose client died has no
  recorded phase and is shown as `unknown`. Scripts are stored once per sha256.
- **CLI.** `foray history` (filters: `--on`, `--script`, `--launch`, `--phase`,
  `-n`) and `foray show <run> [--logs|--script]` read only the history. `foray
  logs` prefers the cluster and falls back to the history when the run is gone.
  Commands that neither record nor read history do not open the database.
- **Small interfaces, composed.** `kube.Cluster` = `Launcher` + `Observer` +
  `Inventory` + `Prober`. `core` declares the image interfaces it consumes
  (`ImageSyncer`, `ImageChecker`) and `images` satisfies them without importing
  core. Consumers take the narrowest interface they need.
- **Errors:** `kube.ErrNotFound`, `ErrForbidden`, `ErrAlreadyExists` are
  wrapped with `%w`, with the original API error still reachable via
  `errors.As`. `core` has `ErrNoProvider`, `ErrRunNotFound`, `*NotConfirmedError`,
  `*plan.Error`, `*ValidationError`. A Job that is already gone counts as
  deleted wherever core deletes one.
- **Observe polls** the Job and its pod (default 1s) instead of watching. It
  needs no resourceVersion or reconnect logic and a second of latency does not
  matter for runs that last minutes. It emits each pod state change once
  (`ImagePullBackOff`, `Unschedulable`, `Running`), streams logs once the
  container starts, waits for them to drain before the terminal observation,
  tolerates 4 consecutive failed polls and ends the stream on the 5th.
- **Logs** come from the Kubernetes log API, which merges stdout and stderr, so
  log events carry stream `output`.
- **Terminal phases** gained `cancelled`.
- **Deployer** is an annotation, not a label (label values cannot hold
  arbitrary names). Labels: `app.kubernetes.io/managed-by`, `foray.olian.me/run-id`,
  `foray.olian.me/launch-id`.
- **`foray doctor` image checks** test that the image resolves in its registry
  *from this machine*. They cannot prove the cluster's nodes can pull it.
- **`foray images sync`** copies the whole multi-platform index by default
  (correct, but can be hundreds of MB); `--platform os/arch` copies one image.
  It transfers nothing when the destination already matches.
- **Go version:** the module targets Go 1.27 (`go 1.27.0`; dependencies require at least 1.25). Linting needs a golangci-lint built with Go ≥ 1.27 (CI pins v2.15).

## Verification status
- Unit and component tests run under the race detector; core and the adapter run
  under goleak; `golangci-lint` (see `.golangci.yml`) is clean.
- The client-go adapter is tested against client-go's **fake clientset**, and
  image sync against an in-memory OCI registry. **No test has run against a real
  API server.** The fake cannot exercise controllers, garbage collection by
  ownerReference, real admission or the real log endpoint. First real-cluster
  run (kind) is the next verification step.

## Open details
- Run against a real cluster (kind) and add an opt-in integration test.
- Notebook header location (first cell?) and execution mode.
- Confirm termination-message path writable under pod defaults on a real
  cluster; param env naming (`FORAY_PARAM_<NAME>`).
- Optional hard enforcement of the lifetime cap with a ValidatingAdmissionPolicy.
- History: no `foray history prune`/`rm` yet (retention prunes at open); runs
  watched with `foray watch` (not launched here) are not recorded.
- Result return beyond the termination message (files, notebook output).
- Replace polling with watches if API load or latency ever matters.
