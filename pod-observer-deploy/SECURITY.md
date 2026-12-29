# Security

## Report a vulnerability

Please don't open a public issue. Use **Report a vulnerability** on this repository's
Security tab. Say which version you run, the chart values that matter, and how to
reproduce it.

## What to know before you run it

- **There is no login.** Whoever can reach the dashboard can read pod logs in every
  namespace and, unless `dashboard.enableActions=false`, apply fixes. The Service is
  ClusterIP and a NetworkPolicy lets nothing in the cluster reach it, so
  `kubectl port-forward` is the way in. Anyone allowed to port-forward to it has this
  access. To share it, put it behind a proxy that authenticates people.
- **The NetworkPolicy needs a CNI that enforces it.** Without one, every pod in the
  cluster can reach the dashboard.
- **The hub has no login either**, and it reaches every cluster you list.
- **Its ServiceAccount is worth protecting.** With fixes enabled it can patch any
  workload in the cluster, which is enough to run code as that workload. Kubernetes
  can't limit `patch` to some fields. `scope.*`, the budgets and the opt-out labels are
  enforced by Pod Observer, not by Kubernetes: they don't bind someone who holds
  its token. Keep others out of its namespace.
- **Masking is pattern-based.** Secrets, emails and card numbers in common formats are
  masked before anything is saved or sent. Other formats can get through. Set
  `anthropic.sendLogs=false` where logs may hold sensitive data.
- **A Claude key typed into the dashboard** is kept in that browser's local storage and
  sent with each request. On a shared machine, use `anthropic.existingSecret` instead.

## What it does to limit damage

- It starts in shadow mode, and any other value than exactly `enforce` means shadow.
- It runs as a non-root user with a read-only filesystem, no capabilities and the default
  seccomp profile. It meets the "restricted" Pod Security profile.
- Write access is granted only for the features you turn on
  ([the list](README.md#before-you-install)). Reading Secrets is off by default.
- Requests from other sites and unknown host names are refused, and names are checked
  before they reach kubectl.
- Every change is written to its log as one JSON line, with who asked for it.
