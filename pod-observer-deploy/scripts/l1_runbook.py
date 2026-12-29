"""
l1_runbook.py. Structured L1 troubleshooting decision tree for Kubernetes pods.

The runbook is a fixed flowchart. Not open-ended LLM reasoning. It follows
deterministic steps for each failure class, attempts safe remediations, verifies
the fix, and builds an escalation packet when it cannot resolve the issue.

Claude is used exactly once: to generate the recommended L2 actions in the
escalation packet. Everything else is deterministic Python.

Entry point:
    result = await run_l1_runbook(pod, namespace, deployment)

Decision tree:
    Observe -> Classify -> Remediate -> Verify -> Resolve or Escalate

Checked first, for any failing Deployment pod:
    Bad deploy / stuck rollout -> rollout undo -> verify
        (newest revision < ROLLBACK_WINDOW_MINUTES old and its pods hard-failing,
         or ProgressDeadlineExceeded; previous revision must be a known-good target)

Failure classes handled at L1:
    OOMKilled            -> patch_memory_limit (≤ 4× original limit) -> verify
    CrashLoopBackOff     -> restart_pod -> verify; disk full -> grow the volume (opt-in);
                            liveness kills a slow starter -> add a startup probe
    ImagePullBackOff     -> force_image_repull -> verify; rate limit -> wait; expired login ->
                            sync the ExternalSecret; bad tag -> escalate
    Pending/Scheduling   -> wait while an autoscaler adds a node, else escalate
    Stuck Terminating    -> force-delete on a lost node (or opt-in), else escalate for approval
    Evicted / PodFailed  -> delete the stale pod object if a controller replaced it, else escalate
    Init container fail  -> escalate if broken image or blocked on a dependency, else restart once
    ConfigError          -> restart if it was a startup race; sync a missing ExternalSecret; else
                            escalate naming the missing object/key
    Probe failure        -> wait + recheck; restart a hung pod, or the only bad one of its revision;
                            CPU pegged -> scale up (opt-in) -> escalate if still failing
    Healthy              -> resolve immediately

Every automatic action is subject to remediators.budget_check(): once a
workload or the cluster has spent its budget, L1 stops acting and escalates.

Usage:
    import asyncio
    from l1_runbook import run_l1_runbook

    result = asyncio.run(
        run_l1_runbook(pod="api-6b9df7-xzp2k", namespace="prod", deployment="api")
    )
    print(result.resolution)          # "resolved" | "escalated" | "needs_human"
    print(result.summary)
    if result.escalation_packet:
        print(result.escalation_packet.model_dump_json(indent=2))
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Optional

import anthropic

import images
import l2
import metrics
import pod_observer as obs
import redact
import remediators as rem
from models import (
    EscalationPacket,
    FailureClass,
    L1Resolution,
    PodPhase,
    PodStatus,
    RemediationResult,
    RunbookResult,
    RunbookStep,
    Severity,
)


# ---------------------------------------------------------------------------
# Step builder helper
# ---------------------------------------------------------------------------

# Per-run state lives in ContextVars, not module globals: the watcher runs
# several runbooks concurrently, and each asyncio task gets its own copy.
_step_counter: ContextVar[int] = ContextVar("step_counter", default=0)
_gitops: ContextVar[Optional[str]] = ContextVar("gitops", default=None)   # e.g. "Argo CD app 'payments'"
_proposal: ContextVar[Optional[dict]] = ContextVar("proposal", default=None)   # approval-tier fix for this run


def _propose(action: str, label: str, why: str, **params) -> None:
    """Record a fix L1 recommends but won't apply on its own (surfaced as an Approve button)."""
    _proposal.set({"action": action, "label": label, "why": why, "params": params})

# enforce: apply fixes. shadow: decide everything, dry-run the first action L1
# would take, record it as "proposed", change nothing. Fails CLOSED: unset, or
# anything that isn't exactly "enforce" (a typo like "enforced"), means shadow.
def _remediation_mode(raw: Optional[str]) -> str:
    mode = (raw or "shadow").strip().lower()
    if mode not in ("shadow", "enforce"):
        logging.getLogger("pod-observer").error(
            "REMEDIATION_MODE=%r is neither 'shadow' nor 'enforce'. Running in SHADOW mode (no fixes applied)", raw)
        return "shadow"
    return mode


REMEDIATION_MODE = _remediation_mode(os.environ.get("REMEDIATION_MODE"))

# Actions that change a workload's spec. A GitOps controller would revert them.
_SPEC_CHANGES = {"patch_memory_limit", "revert_memory_limit", "rollback_deployment", "force_image_repull",
                 "patch_startup_probe", "scale_replicas", "revert_scale_replicas", "use_recreate_strategy"}


class _ShadowStop(Exception):
    """Shadow mode reached the first action L1 would take (validated by dry-run, not applied)."""

    def __init__(self, result: RemediationResult):
        super().__init__(result.message)
        self.result = result


def _step(action: str, finding: str, outcome: str) -> RunbookStep:
    n = _step_counter.get() + 1
    _step_counter.set(n)
    return RunbookStep(
        step_num=n,
        action=action,
        finding=finding,
        outcome=outcome,
        timestamp=datetime.now(timezone.utc).isoformat(),
    )


def _reset_steps() -> None:
    _step_counter.set(0)
    _proposal.set(None)


def _skip_reason(action: str) -> str:
    """Why _auto(action) returned None. For escalation summaries."""
    manager = _gitops.get() if action in _SPEC_CHANGES else None
    return (f"skipped: the workload is managed by {manager}, so change it in Git" if manager
            else "skipped: auto-remediation budget spent, or an engineer is already changing it")


async def _auto(action: str, workload: str, steps: list[RunbookStep],
                remediations: list[RemediationResult], run, budgeted: bool = True) -> Optional[RemediationResult]:
    """
    Run one automatic remediation. `run(dry_run)` performs it.

    Returns None when it must not happen: a spec change to a GitOps-managed
    workload (the next sync would revert it), or the budget is spent. In shadow
    mode it dry-runs the action and raises _ShadowStop instead of applying it.
    `budgeted=False` is for cleanup that doesn't touch running workloads.
    """
    manager = _gitops.get()
    if manager and action in _SPEC_CHANGES:
        steps.append(_step(action, f"Skipped. {workload} is managed by {manager}; a kubectl change would be "
                                   "reverted on the next sync (or cause drift). Make this change in Git.", "escalate"))
        return None
    if rem.changing.get(workload, "L1") != "L1":
        steps.append(_step(action, f"Skipped. {rem.changing[workload]} is changing {workload} right now.", "escalate"))
        return None
    blocked = rem.budget_check(workload) if budgeted else None
    if blocked:
        metrics.inc("pod_observer_budget_exhausted_total")
        steps.append(_step(action, f"Skipped. Auto-remediation budget spent: {blocked}", "escalate"))
        return None
    if budgeted:
        rem.budget_record(workload)
    if REMEDIATION_MODE == "shadow":
        result = await run(True)
        remediations.append(result)
        steps.append(_step(action, f"Shadow mode. Would run {action} on {result.target}. Dry-run: {result.message}",
                           "pass" if result.success else "fail"))
        raise _ShadowStop(result)
    rem.changing[workload] = "L1"           # until this runbook ends (watcher.workload_turn), so the fix is verified first
    result = await run(False)
    rem.audit(action, result, actor="L1 (automatic revert)" if action.startswith("revert_") else "L1 (automatic)")
    remediations.append(result)
    steps.append(_step(action, result.message, "remediated" if result.success else "fail"))
    return result


async def _replace_old_pod(pod: str, namespace: str, workload: str, kind: str, status: PodStatus,
                           steps: list[RunbookStep], remediations: list[RemediationResult]) -> None:
    """
    After a spec change: a StatefulSet won't replace a pod that never got Ready (documented "forced
    rollback"), so the fix would never reach it. Delete it, unless it already is the new revision.
    """
    if kind != "StatefulSet":
        return
    now = await obs.get_pod_status(pod, namespace)
    revision = "controller-revision-hash"
    if now.ready or obs.pod_gone(now) or now.labels.get(revision) != status.labels.get(revision):
        return
    await _auto("restart_pod", f"{namespace}/{workload}", steps, remediations,
                lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True), budgeted=False)


async def _opt_ins(kind: str, workload: str, namespace: str) -> dict:
    """The workload's metadata, for its opt-in annotations. Unreadable = nothing is opted in."""
    try:
        return await obs.get_metadata(kind, workload, namespace)
    except obs.Unreadable:
        return {}


# ---------------------------------------------------------------------------
# Bad-deploy rollback
# ---------------------------------------------------------------------------

ROLLBACK_WINDOW_S = float(os.environ.get("ROLLBACK_WINDOW_MINUTES", "30")) * 60
# A previous revision with no ready pods only counts as known-good if it had
# been live at least this long before the new revision replaced it.
ROLLBACK_MIN_PREV_LIFETIME_S = 600
HUNG_AFTER_S = float(os.environ.get("L1_HUNG_SECONDS", "120"))   # was Ready, now not-ready this long -> hung
NODE_LOST_AFTER_S = 300     # node NotReady / gone this long -> its pods are really lost

_HARD_FAILURE_REASONS = {
    "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "InvalidImageName",
    "CreateContainerConfigError", "CreateContainerError", "RunContainerError", "ErrImageNeverPull",
}


def _ts(iso: Optional[str]) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() if iso else 0.0


# Pod Observer's own changes that create a new revision without being a deploy.
_OWN_REVISIONS = {"patch_memory_limit", "revert_memory_limit", "force_image_repull", "rollout_restart", "patch_startup_probe"}


def own_change(state: dict, namespace: str, workload: str) -> Optional[str]:
    """The fix (by L1 or from the dashboard) that created the newest revision, or None if it was a deploy."""
    rss = state.get("replicasets") or []
    created = _ts(rss[0]["created"]) if rss else 0.0
    # A fix is logged just after its revision appears, so a deploy made later is always newer. 5 s: clock skew.
    return next((a["action"] for a in rem.action_log
                 if a["action"] in _OWN_REVISIONS and a["result"]["success"] and a["at"] >= created - 5
                 and (a["result"]["namespace"], a["result"]["target"]) == (namespace, workload)), None) if created else None


def rollback_decision(state: dict, pod: Optional[str], status: Optional[PodStatus], now: float,
                      own: Optional[str] = None) -> tuple[bool, str]:
    """
    Decide whether this failure is a bad deploy that L1 should roll back.
    Pure function (no I/O) so the rules are easy to test and reason about:

      - there is a previous revision, and the newest one is < ROLLBACK_WINDOW old
        (a revision created by an earlier rollback reuses an OLD ReplicaSet, so
        this also stops rollback ping-pong);
      - either the rollout is stuck (ProgressDeadlineExceeded, or its pods can't
        even be created. ReplicaFailure), or this pod belongs to the newest
        revision and shows a hard failure. Not merely not-ready/pending, which
        every new pod is for a while during a normal rollout. (pod=None: a
        workload-level check with no failing pod.) A pod belongs to a revision by
        name (Deployment ReplicaSets) or its controller-revision-hash label
        (StatefulSet / DaemonSet ControllerRevisions);
      - Pod Observer didn't create the newest revision itself (`own`, see own_change):
        undoing a memory raise would only bring the old limit back. Unless its pods
        can't even be created, where the old revision is better than nothing;
      - the previous revision is a known-good target: it still has ready pods,
        or it had been live ≥ 10 min before being replaced;
      - the two revisions don't run the same mutable image (:latest, :prod…): rolling
        back would re-pull the tag's current. Bad. Build.
    """
    rss = state.get("replicasets") or []
    if len(rss) < 2:
        return False, "No previous revision to roll back to."
    current, previous = rss[0], rss[1]
    age = now - _ts(current["created"])
    if age > ROLLBACK_WINDOW_S:
        return False, (f"Newest revision {current['revision']} is {age / 60:.0f} min old. Outside the "
                       f"{ROLLBACK_WINDOW_S / 60:.0f} min rollback window, so this isn't treated as a bad deploy.")
    if own and not state.get("replica_failure"):
        return False, f"Newest revision {current['revision']} was created by Pod Observer's own {own}, not by a deploy."
    stuck = state.get("progress_reason") == "ProgressDeadlineExceeded" or bool(state.get("replica_failure"))
    if not stuck:
        if pod is None or status is None:
            return False, "No failing pod and the rollout isn't stuck. Nothing to roll back."
        rev = status.labels.get("controller-revision-hash")
        belongs = pod.startswith(f"{current['name']}-") or bool(rev) and current["name"] in (rev, f"{current['name'].rsplit('-', 1)[0]}-{rev}")
        if not belongs:
            return False, f"Pod isn't from the newest revision ({current['name']}), so rollback wouldn't help."
        waiting = {cs.waiting.reason for cs in status.container_statuses + status.init_container_statuses
                   if cs.waiting and cs.waiting.reason}
        oom_loop = any(cs.last_state and cs.last_state.reason == "OOMKilled" and cs.restart_count >= 2
                       for cs in status.container_statuses)
        if not (waiting & _HARD_FAILURE_REASONS or oom_loop):
            return False, "No hard failure on the new revision yet (only not-ready/pending). Leaving the rollout alone."
    same_mutable = [i for i in current.get("images") or [] if i in (previous.get("images") or []) and images.is_mutable(i)]
    if same_mutable and sorted(current.get("images") or []) == sorted(previous.get("images") or []):
        return False, (f"Revisions {current['revision']} and {previous['revision']} use the same mutable image "
                       f"({', '.join(same_mutable)}): rolling back re-pulls whatever that tag points to now, not the "
                       "old build. Redeploy a pinned version (a release tag or @sha256 digest) instead.")
    lived = _ts(current["created"]) - _ts(previous["created"])
    if previous["ready"] == 0 and lived < ROLLBACK_MIN_PREV_LIFETIME_S:
        return False, (f"Previous revision {previous['revision']} has no ready pods and was live only "
                       f"{lived / 60:.0f} min. Not a known-good rollback target.")
    why = (f"rollout stuck: {state.get('replica_failure') or state.get('progress_message') or 'ProgressDeadlineExceeded'}" if stuck
           else f"revision {current['revision']} is failing {age / 60:.0f} min after it was deployed")
    return True, f"Bad deploy. {why}. Rolling back to revision {previous['revision']} ({', '.join(previous['images'])})."


async def _try_rollback(
    pod: Optional[str],
    namespace: str,
    deployment: str,
    status: Optional[PodStatus],
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    kind: str = "Deployment",
) -> Optional[tuple[L1Resolution, Severity, str, dict]]:
    """Roll back a bad deploy. None = not a bad deploy, continue with the normal decision tree."""
    state = await obs.get_rollout_state(deployment, namespace, kind)
    ok, why = rollback_decision(state, pod, status, time.time(), own_change(state, namespace, deployment))
    steps.append(_step("check_recent_rollout", why, "pass"))
    if not ok:
        return None
    evidence = {"decision": why, "rollout": state}
    result = await _auto("rollback_deployment", f"{namespace}/{deployment}", steps, remediations,
                         lambda dry: rem.rollback_deployment(deployment=deployment, namespace=namespace, dry_run=dry,
                                                             kind=kind.lower()))
    if result is None:
        manager = _gitops.get()
        how = (f"it's managed by {manager}. Revert the change in Git"
               f"{' (or `argocd app rollback`)' if manager and manager.startswith('Argo') else ''}" if manager
               else "the auto-remediation budget is spent, or an engineer is already changing it; roll back manually")
        return L1Resolution.ESCALATED, Severity.P1, f"{why} Not rolled back. {how}.", evidence
    if result.success and pod and status:
        await _replace_old_pod(pod, namespace, deployment, kind, status, steps, remediations)
    if result.success:
        healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
        steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
        if healthy:
            return L1Resolution.RESOLVED, Severity.P2, f"{why} Rollback healthy. {msg}", evidence
    return (L1Resolution.ESCALATED, Severity.P1,
            f"{why} Rollback {'applied but pods are still unhealthy' if result.success else 'failed: ' + result.message}",
            evidence)


# ---------------------------------------------------------------------------
# Escalation packet builder
# ---------------------------------------------------------------------------

async def _build_escalation_packet(
    pod: str,
    namespace: str,
    severity: Severity,
    failure_class: str,
    summary: str,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: Optional[PodStatus],
    evidence: dict,
    api_key: Optional[str] = None,
) -> EscalationPacket:
    """
    Build a structured L2 handoff packet.
    Claude generates the recommended_l2_actions list based on the evidence.
    """
    l2_actions = await _generate_l2_actions(
        pod=pod,
        namespace=namespace,
        failure_class=failure_class,
        summary=summary,
        evidence=evidence,
        steps=steps,
        remediations=remediations,
        api_key=api_key,
    )

    return EscalationPacket(
        pod=pod,
        namespace=namespace,
        severity=severity,
        created_at=datetime.now(timezone.utc).isoformat(),
        failure_class=failure_class,
        summary=summary,
        steps_taken=steps,
        remediations_attempted=remediations,
        current_pod_state=status.model_dump() if status else None,
        evidence=evidence,
        recommended_l2_actions=l2_actions,
    )


async def _generate_l2_actions(
    pod: str,
    namespace: str,
    failure_class: str,
    summary: str,
    evidence: dict,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    api_key: Optional[str] = None,
) -> list[str]:
    """
    Ask Claude to generate a concise list of recommended L2 actions
    based on the full context of what L1 tried and found.
    Returns a list of action strings.
    """
    try:
        client = anthropic.AsyncAnthropic(
            api_key=api_key or os.environ.get("ANTHROPIC_API_KEY", ""),
            timeout=20, max_retries=1,      # the incident holds one of the watcher's few slots while this runs
        )
        if not client.api_key:
            return _fallback_l2_actions(failure_class)

        steps_text = "\n".join(
            f"  {s.step_num}.[{s.outcome}] {s.action}: {s.finding}"
            for s in steps
        )
        rem_text = "\n".join(
            f"  {r.action}/{r.target}: {'ok' if r.success else 'fail'} {r.message}"
            for r in remediations
        ) or "  none"

        evidence_text = _format_evidence(redact.scrub(evidence))   # redact before truncating

        prompt = f"""SRE escalating a K8s pod issue L1->L2.

Pod: {pod} | ns: {namespace} | failure: {failure_class}
Summary: {summary}

Steps:
{steps_text}

Remediations:
{rem_text}

Evidence:
{evidence_text}

List 3-6 concrete L2 actions, kubectl commands where relevant. Numbered list only, nothing else."""

        response = await metrics.claude("l1", client.messages.create(
            model=metrics.MODEL,
            max_tokens=400,
            # Evidence carries logs/events: redact, and withhold log lines entirely if CLAUDE_SEND_LOGS=false.
            messages=[{"role": "user", "content": redact.for_prompt(prompt, withhold=redact.log_lines(evidence))}],
        ))

        text = response.content[0].text.strip()
        # Parse numbered list
        actions = []
        for line in text.splitlines():
            line = line.strip()
            if line and (line[0].isdigit() or line.startswith("-")):
                # Strip leading "1. " or "- "
                clean = line.lstrip("0123456789.-) ").strip()
                if clean:
                    actions.append(clean)
        return actions if actions else _fallback_l2_actions(failure_class)

    except Exception as e:
        logging.getLogger("pod-observer").warning("l1: Claude gave no next steps, using the built-in ones. %s: %s", type(e).__name__, e)
        return _fallback_l2_actions(failure_class)


def _format_evidence(evidence: dict, max_chars: int = 250) -> str:
    """
    Flatten evidence into compact 'key: value' lines instead of pretty-printed
    JSON. Avoids spending prompt tokens on braces/quotes/indentation and on
    Python's list repr (brackets, escaped quotes) for list-valued fields.
    """
    lines = []
    for key, value in evidence.items():
        if isinstance(value, list):
            text = "; ".join(str(v) for v in value)
        elif isinstance(value, dict):
            text = json.dumps(value, separators=(",", ":"))
        else:
            text = str(value)
        lines.append(f"{key}: {text[:max_chars]}")
    return "\n".join(lines)


def _fallback_l2_actions(failure_class: str) -> list[str]:
    """Static fallback when Claude is unavailable."""
    base = [
        "Review kubectl describe pod output for the affected pod",
        "Check application logs from the last 24 hours for patterns",
        "Verify recent deployments with: kubectl rollout history deployment/<name>",
    ]
    specific = {
        "OOMKilled": [
            "Profile memory usage under load (heap dump if Java/Node, pprof if Go)",
            "Review memory limits vs actual working set across all environments",
            "Consider enabling VPA for automatic limit tuning",
        ],
        "CrashLoopBackOff": [
            "Check for environment variable or secret changes that correlate with crashes",
            "Review application startup sequence for dependency ordering issues",
            "Enable debug logging and capture a full crash cycle",
        ],
        "ImagePullError": [
            "Verify the image tag exists: docker manifest inspect <image>:<tag>",
            "Check imagePullSecrets are correctly set and not expired",
            "Review registry access logs for auth errors",
        ],
        "FailedScheduling": [
            "Run: kubectl describe nodes to check allocatable resources",
            "Review node affinity/taints against pod tolerations",
            "Consider adding nodes to the cluster or right-sizing resource requests",
        ],
    }
    return base + specific.get(failure_class, [])


# ---------------------------------------------------------------------------
# Phase-specific runbook branches
# ---------------------------------------------------------------------------

async def _pods_blocked(workload: str, namespace: str, kind: str) -> Optional[str]:
    """Why the workload's new pods can't come up (FailedCreate / unschedulable), or None."""
    if kind == "Deployment":
        state = await obs.get_rollout_state(workload, namespace)
        if state.get("replica_failure"):
            return state["replica_failure"]
    for p in await obs.get_namespace_pods(namespace):
        # The prefix is only a cheap filter: web-admin's pods aren't web's.
        if (p.name.startswith(f"{workload}-") and p.phase == "Pending"
                and await obs.resolve_owning_workload(p.name, namespace) == (kind, workload)):
            st = await obs.get_pod_status(p.name, namespace)
            if st.conditions.get("PodScheduled") == "False":
                return f"pod {p.name} can't be scheduled"
    return None


async def _handle_crash_loop(
    pod: str,
    namespace: str,
    deployment: Optional[str],
    kind: str,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """Handle CrashLoopBackOff and OOMKilled."""

    # Diagnose crash (parallel gather under the hood)
    diagnosis = await obs.diagnose_crash(pod, namespace)
    steps.append(_step(
        "diagnose_crash",
        f"exit_code={diagnosis.exit_code}, reason={diagnosis.kill_reason}, "
        f"restarts={diagnosis.restart_count}",
        "pass",
    ))

    evidence = {
        "failure_class":  diagnosis.failure_class.value,
        "container":      diagnosis.container,
        "exit_code":      diagnosis.exit_code,
        "kill_reason":    diagnosis.kill_reason,
        "restart_count":  diagnosis.restart_count,
        "previous_logs":  diagnosis.previous_logs[-20:],
        "memory_limit":   diagnosis.memory_limit,
        "memory_usage":   diagnosis.memory_usage,
        "events":         [e.model_dump() for e in diagnosis.recent_events[:5]],
    }

    # --- OOMKilled branch ---
    if diagnosis.failure_class == FailureClass.OOM_KILLED:
        if diagnosis.memory_limit and deployment:
            result = await _auto(
                "patch_memory_limit", f"{namespace}/{deployment}", steps, remediations,
                lambda dry: rem.patch_memory_limit(deployment=deployment, namespace=namespace, container=diagnosis.container,
                                                   increase_pct=50.0, kind=kind.lower(), dry_run=dry),
            )

            if result and result.success:
                await _replace_old_pod(pod, namespace, deployment, kind, status, steps, remediations)
                # Verify
                await asyncio.sleep(30)
                healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=120)
                steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))

                if healthy:
                    return (
                        L1Resolution.RESOLVED, Severity.P2,
                        f"OOMKilled resolved. Memory limit increased. {result.message}",
                        evidence,
                    )

                # Made it WORSE? New pods that can't be created / scheduled -> put the old limit back.
                blocked = await _pods_blocked(deployment, namespace, kind)
                if blocked:
                    previous = diagnosis.memory_limit
                    steps.append(_step("check_regression", f"After the patch new pods are blocked: {blocked}", "fail"))
                    await _auto("revert_memory_limit", f"{namespace}/{deployment}", steps, remediations,
                                lambda dry: rem.patch_memory_limit(deployment=deployment, namespace=namespace,
                                                                   container=diagnosis.container, new_limit=previous, kind=kind.lower(), dry_run=dry),
                                budgeted=False)
                    await _replace_old_pod(pod, namespace, deployment, kind, await obs.get_pod_status(pod, namespace),
                                           steps, remediations)
                    return (L1Resolution.ESCALATED, Severity.P1,
                            f"OOMKilled. Raising the memory limit left new pods blocked ({blocked}), so L1 reverted it "
                            f"to {previous}. The container needs more memory than the cluster/quota can give it.",
                            evidence)

            return (
                L1Resolution.ESCALATED, Severity.P2,
                f"OOMKilled. Memory patch "
                f"{'applied but pod still unhealthy' if result and result.success else result.message if result else _skip_reason('patch_memory_limit')}. "
                f"Memory: limit={diagnosis.memory_limit}, usage={diagnosis.memory_usage}.",
                evidence,
            )
        else:
            steps.append(_step(
                "patch_memory_limit",
                "Skipped. No owning workload resolved or no existing limit to increase",
                "escalate",
            ))
            return (
                L1Resolution.ESCALATED, Severity.P2,
                f"OOMKilled. Not auto-patched: "
                f"{'no memory limit set to raise' if not diagnosis.memory_limit else 'no owning workload was passed to this run'}. "
                f"Memory limit: {diagnosis.memory_limit}, usage: {diagnosis.memory_usage}.",
                evidence,
            )

    # --- Exit 127 (binary not found). Image issue, L1 cannot fix ---
    if diagnosis.exit_code == 127:
        steps.append(_step(
            "classify_exit_code",
            "Exit 127. Entrypoint binary not found in image. Image issue.",
            "escalate",
        ))
        return (
            L1Resolution.ESCALATED, Severity.P1,
            "Exit 127: entrypoint binary not found. Image is broken. Needs L2 to fix Dockerfile and rebuild.",
            evidence,
        )

    # --- Exit 126 (permission) ---
    if diagnosis.exit_code == 126:
        steps.append(_step(
            "classify_exit_code",
            "Exit 126. Entrypoint not executable (permission denied).",
            "escalate",
        ))
        return (
            L1Resolution.ESCALATED, Severity.P2,
            "Exit 126: entrypoint permission denied. Needs L2 to fix Dockerfile (chmod +x).",
            evidence,
        )

    # --- Disk full: a restart finds the same full disk ---
    full = next((line for line in reversed(diagnosis.previous_logs[-30:]) if "no space left on device" in line.lower()), None)
    if full:
        return await _handle_disk_full(pod, namespace, deployment, kind, diagnosis.container, full, steps, remediations, status, evidence)

    # --- Liveness probe killing a slow starter: restarting can't help; a startup probe can ---
    # ("…will be restarted" is a Normal event and isn't in recent_events. Key on the Warning
    # plus a SIGKILL/SIGTERM exit that isn't an OOM.)
    event_text = " ".join(e.message for e in diagnosis.recent_events).lower()
    if "liveness probe failed" in event_text and diagnosis.exit_code in (137, 143) and deployment:
        container = next((cs.name for cs in status.container_statuses if cs.restart_count), None)
        _propose("patch_startup_probe", "Add a startup probe",
                 "The liveness probe is killing the container before it finishes starting.",
                 deployment=deployment, namespace=namespace, kind=kind.lower(), container=container)
        # Not Ready since the pod started: it never got to run, so more time to start can't hide a hang.
        # Without a readiness probe a pod counts as Ready at once, and that can't be told: ask.
        if status.start_time and status.ready_since and _ts(status.ready_since) <= _ts(status.start_time) + 5:
            result = await _auto("patch_startup_probe", f"{namespace}/{deployment}", steps, remediations,
                                 lambda dry: rem.patch_startup_probe(deployment=deployment, namespace=namespace, container=container,
                                                                     kind=kind.lower(), dry_run=dry))
            if result and result.success:
                _proposal.set(None)             # applied: nothing left to approve
                await _replace_old_pod(pod, namespace, deployment, kind, status, steps, remediations)
                healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=360)
                steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
                if healthy:
                    return (L1Resolution.RESOLVED, Severity.P2,
                            f"The liveness probe was killing a slow starter. {result.message} {msg}", evidence)
                return (L1Resolution.ESCALATED, Severity.P2,
                        f"The liveness probe kills the container during startup. {result.message} It still isn't healthy, "
                        "so slow startup isn't the whole problem.", evidence)
        steps.append(_step("check_liveness_kills", "Liveness probe is killing the container during startup. "
                                                   "proposing a startup probe (needs approval).", "needs_human"))
        return (L1Resolution.NEEDS_HUMAN, Severity.P2,
                "The liveness probe keeps killing the container before it finishes starting. Restarting won't help. "
                "approve adding a startup probe (lets it take up to 5 minutes to start).", evidence)

    # --- Crashing because a dependency is down: restarting won't help ---
    log_text = " ".join(diagnosis.previous_logs[-30:]).lower()
    dependency = next((p for p in _DEPENDENCY_PATTERNS if p in log_text), None)
    if dependency:
        steps.append(_step("check_dependency", f"Logs show '{dependency}'. A dependency is unreachable; not restarting.",
                           "escalate"))
        return (L1Resolution.ESCALATED, Severity.P2,
                f"Crashing because a dependency is unreachable ('{dependency}' in its logs). Restarting won't help; "
                f"check the service it connects to. Last log lines: {' | '.join(diagnosis.previous_logs[-3:])}",
                evidence)

    # --- CrashLoopBackOff with exit 1 (app error). Try restart ---
    if deployment:
        result = await _auto(
            "restart_pod", f"{namespace}/{deployment}", steps, remediations,
            lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True),
        )

        if result and result.success:
            await asyncio.sleep(40)
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=120)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))

            if healthy:
                return (
                    L1Resolution.RESOLVED, Severity.P2,
                    f"CrashLoopBackOff resolved by pod restart. {msg}",
                    evidence,
                )

    changes = await obs.recent_config_changes(pod, namespace)
    evidence["recent_config_changes"] = changes
    return (
        L1Resolution.ESCALATED, Severity.P2,
        f"CrashLoopBackOff (exit {diagnosis.exit_code}). Restart {'did not resolve' if remediations else _skip_reason('restart_pod') if deployment else 'not attempted (no owning workload)'}. "
        + (f"It started after a config change: {'; '.join(changes)}. " if changes else "")
        + f"Last log lines: {' | '.join(diagnosis.previous_logs[-3:])}",
        evidence,
    )


async def _handle_disk_full(
    pod: str, namespace: str, deployment: Optional[str], kind: str, container: Optional[str], line: str,
    steps: list[RunbookStep], remediations: list[RemediationResult], status: PodStatus, evidence: dict,
) -> tuple[L1Resolution, Severity, str, dict]:
    """
    Grow the full volume if its workload set a max-volume-size. A volume can't be shrunk again, so
    it must be clear WHICH one is full: the log names a path on it, or it's the container's only
    volume, no other path is named and the node's own disk is fine.
    """
    claims = await obs.pod_claims(pod, namespace, container) or []
    named = [(len(m), c["claim"]) for c in claims for m in c["mounts"] if re.search(re.escape(m) + r"(?![\w.-])", line)]
    claim = max(named)[1] if named else None
    if not claim and len(claims) == 1 and not re.search(r"(?<![\w.])/[\w.-]+/", line):
        node = await obs.check_pod_node_pressure(pod, namespace)
        claim = claims[0]["claim"] if node.conditions and not node.pressured else None
    evidence["disk_full"] = {"log_line": line, "volume_claim": claim}
    steps.append(_step("check_disk_full", f"Disk full: {line[:200]}. " + (f"Volume claim {claim}." if claim else "Not clear which disk."), "pass"))
    how = "Free some space, or give the disk more."
    if claim and deployment:
        cap = ((await _opt_ins(kind, deployment, namespace)).get("annotations") or {}).get(obs.MAX_VOLUME_SIZE_KEY)
        how = f"Free some space or grow PVC {claim}. L1 grows it itself if the workload sets {obs.MAX_VOLUME_SIZE_KEY}."
        if cap:
            result = await _auto("grow_volume", f"{namespace}/{deployment}", steps, remediations,
                                 lambda dry: rem.grow_volume(claim, namespace, cap, dry_run=dry))
            how = result.message if result else f"Growing PVC {claim} was {_skip_reason('grow_volume')}."
            if result and result.success:
                await _auto("restart_pod", f"{namespace}/{deployment}", steps, remediations,
                            lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True), budgeted=False)
                healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
                steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
                if healthy:
                    return L1Resolution.RESOLVED, Severity.P2, f"The disk was full. {result.message} {msg}", evidence
    return (L1Resolution.ESCALATED, Severity.P1,
            f"Crashing because its disk is full ({line.strip()[:200]}). Restarting won't help. {how}", evidence)


REGISTRY_WAIT_S   = 900     # rate-limited pulls: the kubelet keeps retrying by itself
AUTOSCALER_WAIT_S = 600     # a new node usually joins well within this


def _pull_error(status: PodStatus, events: list) -> str:
    """The latest pull failure in the kubelet's words. Older events can name a problem that's already gone."""
    waiting = " ".join(cs.waiting.message for cs in status.init_container_statuses + status.container_statuses
                       if cs.waiting and cs.waiting.message)
    return f"{waiting} {next((e.message for e in events if 'failed to pull' in e.message.lower()), '')}".lower()


def _rate_limited(text: str) -> bool:
    return any(k in text for k in ("toomanyrequests", "too many requests", "pull rate limit"))      # not "429": tags contain digits


async def _wait_out(pod: str, namespace: str, failure_class: FailureClass, status: PodStatus,
                    steps: list[RunbookStep]) -> Optional[tuple[L1Resolution, Severity, str, dict]]:
    """
    Problems that clear by themselves: a registry rate limit (restarts and rollbacks only pull
    more), and a node the autoscaler is adding. The watcher looks again while this returns
    WAITING; None = not that, or it took too long.
    """
    if failure_class == FailureClass.IMAGE_PULL and status.ready_since:
        waited = time.time() - _ts(status.ready_since)
        if waited < REGISTRY_WAIT_S and _rate_limited(_pull_error(status, await obs.get_pod_events(pod, namespace))):
            steps.append(_step("classify_image_pull", "The registry is rate-limiting pulls. Waiting: restarting would only pull more.", "pass"))
            return (L1Resolution.WAITING, Severity.P3, "The registry is rate-limiting image pulls. Kubernetes retries by itself; "
                    f"L1 escalates if it lasts {REGISTRY_WAIT_S // 60} min.", {})
    if failure_class == FailureClass.PENDING_SCHEDULE and status.scheduled_since:
        waited = time.time() - _ts(status.scheduled_since)
        events = await obs.get_pod_events(pod, namespace) if waited < AUTOSCALER_WAIT_S else []
        verdict = next((e for e in events if e.reason in ("TriggeredScaleUp", "NotTriggerScaleUp", "Nominated")), None)   # newest first
        if verdict and verdict.reason != "NotTriggerScaleUp":
            steps.append(_step("check_autoscaler", f"An autoscaler is adding room: {verdict.message[:200]}", "pass"))
            return (L1Resolution.WAITING, Severity.P3, "No room yet, but an autoscaler is adding a node for this pod. "
                    f"L1 escalates if it takes over {AUTOSCALER_WAIT_S // 60} min.", {})
    return None


async def _sync_secrets(names: set[str], namespace: str, deployment: Optional[str], steps: list[RunbookStep],
                        remediations: list[RemediationResult]) -> bool:
    """Have External Secrets fetch these Secrets again. True if it did. Tried once an hour per workload."""
    if not (names and deployment) or rem.acted_recently(f"{namespace}/{deployment}"):
        return False
    results = []
    for name in await obs.external_secrets_for(names, namespace):
        results.append(await _auto("sync_external_secret", f"{namespace}/{deployment}", steps, remediations,
                                   lambda dry, n=name: rem.sync_external_secret(n, namespace, dry_run=dry), budgeted=not results))
    return bool(results) and all(r and r.success for r in results)


def _secrets_named(text: str) -> set[str]:
    """Secrets the kubelet says are missing, or miss a key. (By default L1 may not read Secrets, so its message is all there is.)"""
    return set(re.findall(r'secret "([\w.-]+)" not found', text)) | set(re.findall(r"in Secret [\w.-]+/([\w.-]+)", text))


async def _handle_image_pull(
    pod: str,
    namespace: str,
    deployment: Optional[str],
    kind: str,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """Handle ImagePullBackOff."""

    # Check if it's a tag issue or transient
    events = await obs.get_pod_events(pod, namespace)
    # kubelet reports pull failures as reason "Failed" / "BackOff" with the detail in the MESSAGE.
    pull_errors = [e for e in events if any(k in f"{e.reason} {e.message}".lower() for k in ("pull", "image"))]

    # "manifest unknown" or "not found" -> bad tag, L1 cannot fix
    is_bad_tag = any(
        kw in (e.message.lower()) for e in pull_errors
        for kw in ("manifest unknown", "not found", "does not exist", "invalid reference")
    )
    unpullable = next((cs.waiting.reason for cs in status.init_container_statuses + status.container_statuses
                       if cs.waiting and cs.waiting.reason in ("InvalidImageName", "ErrImageNeverPull")), None)

    evidence = {
        "pull_events": [e.model_dump() for e in pull_errors[:3]],
        "image": status.container_statuses[0].image if status.container_statuses else "unknown",
    }

    # Registry auth: restarting pulls with the same (missing / wrong) credentials, so don't.
    pull_text = " ".join(e.message.lower() for e in pull_errors)
    if any(k in pull_text for k in ("unauthorized", "authentication required", "no basic auth credentials",
                                    "pull access denied", "403 forbidden")):
        secrets = await obs.secrets_exist(status.image_pull_secrets, namespace)
        detail = (", ".join(f"{n} ({state})" for n, state in secrets.items()) if secrets
                  else "the pod has no imagePullSecrets")
        steps.append(_step("classify_image_pull", f"Registry refused the pull (auth). imagePullSecrets: {detail}.", "escalate"))
        evidence["image_pull_secrets"] = secrets
        # Registry logins expire. If External Secrets manages this one, a fresh copy may be a sync away.
        if await _sync_secrets(set(status.image_pull_secrets), namespace, deployment, steps, remediations):
            await _auto("restart_pod", f"{namespace}/{deployment}", steps, remediations,
                        lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True), budgeted=False)
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            if healthy:
                return L1Resolution.RESOLVED, Severity.P2, f"The registry login had expired. Synced it from External Secrets. {msg}", evidence
        return (L1Resolution.ESCALATED, Severity.P1,
                f"ImagePullBackOff. The registry refused credentials for {evidence['image']} ({detail}). "
                "Fix or add the pull secret (or the repo name, if it doesn't exist); restarting won't help.", evidence)

    if unpullable:
        steps.append(_step("classify_image_pull", f"{unpullable}: retrying can't help.", "escalate"))
        why = ("the image name isn't valid" if unpullable == "InvalidImageName"
               else "imagePullPolicy is Never and the image isn't on the node")
        return L1Resolution.ESCALATED, Severity.P1, f"{unpullable}: {why} ({evidence['image']}). Fix the workload and redeploy.", evidence

    if _rate_limited(_pull_error(status, events)):
        steps.append(_step("classify_image_pull", "Still rate-limited by the registry. Not restarting: that only pulls more.", "escalate"))
        return (L1Resolution.ESCALATED, Severity.P2,
                f"ImagePullBackOff. The registry keeps rate-limiting pulls of {evidence['image']}. Log in to the registry "
                "(imagePullSecrets) for a higher limit, or pull through a mirror.", evidence)

    if is_bad_tag:
        steps.append(_step(
            "classify_image_pull",
            "Image tag not found in registry. Cannot auto-fix.",
            "escalate",
        ))
        return (
            L1Resolution.ESCALATED, Severity.P1,
            "ImagePullBackOff. Image tag does not exist. L2 must fix image reference and redeploy.",
            evidence,
        )

    # Transient pull error. Try a rollout restart; a StatefulSet wouldn't roll past the stuck pod, so there restart just that pod.
    if deployment:
        action = "restart_pod" if kind == "StatefulSet" else "force_image_repull"
        result = await _auto(
            action, f"{namespace}/{deployment}", steps, remediations,
            (lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True)) if kind == "StatefulSet" else
            (lambda dry: rem.force_image_repull(deployment=deployment, namespace=namespace, kind=kind.lower(), dry_run=dry)),
        )

        if result and result.success:
            await asyncio.sleep(30)
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=120)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            if healthy:
                return (
                    L1Resolution.RESOLVED, Severity.P3,
                    f"ImagePullBackOff resolved by a restart (transient registry issue). {msg}",
                    evidence,
                )

    return (
        L1Resolution.ESCALATED, Severity.P2,
        "ImagePullBackOff. "
        + ("A restart did not resolve it. Registry auth or network issue likely." if remediations
           else f"Restart {_skip_reason('force_image_repull') if deployment else 'not attempted (no owning workload)'}."),
        evidence,
    )


async def _handle_pending(
    pod: str,
    namespace: str,
    steps: list[RunbookStep],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """Handle Pending pods. Always escalate (scheduling fixes are not L1)."""

    diagnosis = await obs.diagnose_pending(pod, namespace)
    steps.append(_step(
        "diagnose_pending",
        diagnosis.summary[:200],
        "escalate",
    ))

    evidence = {
        "scheduling_events": [e.model_dump() for e in diagnosis.scheduling_events[:5]],
        "node_pressure":     diagnosis.node_pressure_nodes,
        "unbound_pvcs":      diagnosis.unbound_pvcs,
        "resource_requests": [r.model_dump() for r in diagnosis.resource_requests],
    }

    severity = Severity.P1 if diagnosis.node_pressure_nodes else Severity.P2

    return (
        L1Resolution.ESCALATED,
        severity,
        f"Pod stuck in Pending. L1 cannot fix scheduling issues. {diagnosis.summary}",
        evidence,
    )


async def _restart_odd_one_out(
    pod: str, namespace: str, deployment: Optional[str], kind: str, not_ready_since: float,
    steps: list[RunbookStep], remediations: list[RemediationResult], evidence: dict,
) -> Optional[tuple[L1Resolution, Severity, str, dict]]:
    """
    This pod isn't Ready, but others of the same revision are: the image, config and dependencies
    work, so it's this pod (a stale connection, a bad node). Restart it, once an hour per workload.
    None = that's not the case. Never for a StatefulSet: its pods have roles, and a restart can
    interrupt a replica that's still copying data.
    """
    if not deployment or kind == "StatefulSet" or rem.acted_recently(f"{namespace}/{deployment}"):
        return None
    siblings = await obs.ready_siblings(pod, namespace)
    if not siblings:
        return None
    # Give it three times as long as the slowest healthy one took to start.
    left = not_ready_since + max(HUNG_AFTER_S, 3 * max(s["start_s"] for s in siblings)) - time.time()
    evidence["ready_siblings"] = [s["name"] for s in siblings]
    steps.append(_step("compare_siblings", f"{len(siblings)} other pod(s) of the same revision are Ready"
                                           + (f"; this one may still be starting ({left:.0f}s to go)." if left > 0 else "."), "pass"))
    if left > 120:
        return None
    if left > 0:
        await asyncio.sleep(left)
        if (await obs.get_pod_status(pod, namespace)).ready:
            return L1Resolution.RESOLVED, Severity.P3, "The pod was slow to start and is Ready now.", evidence
    result = await _auto("restart_pod", f"{namespace}/{deployment}", steps, remediations,
                         lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True))
    if not (result and result.success):
        return None
    healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
    steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
    if healthy:
        return (L1Resolution.RESOLVED, Severity.P2,
                f"Only this pod was failing; {len(siblings)} other(s) of the same revision were Ready. Restarted it. {msg}", evidence)
    return (L1Resolution.ESCALATED, Severity.P2,
            f"One pod keeps failing its readiness check while {len(siblings)} other(s) of the same revision are Ready, "
            f"and a restart didn't fix it. Check node {(evidence.get('node') or '?')}.", evidence)


async def _handle_probe_failure(
    pod: str,
    namespace: str,
    deployment: Optional[str],
    kind: str,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """
    Running but not Ready.
      - transient -> it recovers while we wait;
      - readiness endpoint answers 5xx -> the app is up but reports itself unhealthy
        (usually a dependency) -> escalate, a restart won't help;
      - never became Ready since it started -> startup / probe problem -> escalate;
      - WAS Ready and has hung ≥ HUNG_AFTER_S -> restart it. Unless its CPU is
        pegged at the limit, where a restart only buys minutes -> propose scaling.
    """
    events = await obs.get_pod_events(pod, namespace)
    probe_events = [e for e in events if "probe" in e.reason.lower() or "probe" in e.message.lower()]
    steps.append(_step("check_probe_events", f"{len(probe_events)} probe failure events found",
                       "pass" if probe_events else "fail"))

    # Wait 30s and recheck. Transient probe failures resolve on their own
    steps.append(_step("wait_recheck", "Waiting 30s for transient probe failure to self-heal…", "pass"))
    await asyncio.sleep(30)

    new_status = await obs.get_pod_status(pod, namespace)
    if new_status.ready:
        steps.append(_step("verify_ready", "Pod became Ready after waiting.", "pass"))
        return (L1Resolution.RESOLVED, Severity.P3, "Probe failure was transient. Pod recovered without intervention.",
                {"probe_events": [e.model_dump() for e in probe_events[:3]]})

    evidence = {
        "probe_events": [e.model_dump() for e in probe_events[:5]],
        "conditions":   new_status.conditions,
        "container_states": [cs.model_dump() for cs in new_status.container_statuses],
        "node":         new_status.node,
    }
    text = " ".join(e.message.lower() for e in probe_events)
    answers_5xx = bool(re.search(r"statuscode: 5\d\d", text))
    started = max((_ts(cs.started_at) for cs in new_status.container_statuses if cs.started_at), default=0.0)
    unready_since = _ts(new_status.ready_since)
    never_ready = not started or unready_since <= started + 5
    # It keeps dying and L1 happened to look while it was up again: a crash loop, not a probe problem.
    if never_ready and any(not cs.ready and cs.restart_count and cs.last_state and cs.last_state.exit_code
                           for cs in new_status.container_statuses):
        steps.append(_step("classify_probe", "The container keeps exiting before it gets Ready. Treating it as a crash loop.", "pass"))
        return await _handle_crash_loop(pod, namespace, deployment, kind, steps, remediations, new_status)
    if started and (answers_5xx or never_ready):
        fixed = await _restart_odd_one_out(pod, namespace, deployment, kind, max(started, unready_since), steps, remediations, evidence)
        if fixed:
            return fixed
    if answers_5xx:
        steps.append(_step("classify_probe", "Readiness endpoint answers HTTP 5xx. The app is up but reports itself "
                                             "unhealthy.", "escalate"))
        return (L1Resolution.ESCALATED, Severity.P2,
                "Not Ready: the app is running but its readiness endpoint returns HTTP 5xx. It's reporting a "
                "dependency or internal check as down. Restarting won't help; check what its health check depends on.",
                evidence)

    if never_ready:
        steps.append(_step("classify_probe", "Never became Ready since it started. A startup or probe problem.", "escalate"))
        return (L1Resolution.ESCALATED, Severity.P2,
                "Pod has never become Ready since it started. The readiness probe or the app's startup is failing. "
                "Check the probe's path/port and the startup logs.", evidence)

    hung_for = time.time() - unready_since
    evidence["not_ready_seconds"] = round(hung_for)
    if deployment and hung_for >= HUNG_AFTER_S:
        usage = await obs.get_pod_resource_usage(pod, namespace)
        pegged = [c.container for c in usage.containers
                  if c.cpu_usage and c.limits.cpu
                  and obs._parse_k8s_quantity(c.cpu_usage) >= 0.9 * obs._parse_k8s_quantity(c.limits.cpu)]
        if pegged:
            has_hpa = await obs.has_hpa(kind, deployment, namespace)
            desired = (await obs.get_deployment_conditions(deployment, namespace)).replicas_desired if kind == "Deployment" else 0
            # desired is 0 when it couldn't be read. Past the cap, "one more" would really be a scale-DOWN to it.
            can_scale = has_hpa is False and 0 < desired < rem.MAX_REPLICA_SCALE
            if can_scale:
                _propose("scale_replicas", f"Scale to {desired + 1} replicas",
                         f"CPU is pegged at the limit ({', '.join(pegged)}) and the pod stopped answering.",
                         deployment=deployment, namespace=namespace, kind=kind.lower(), replicas=desired + 1)
                cap = ((await _opt_ins(kind, deployment, namespace)).get("annotations") or {}).get(obs.MAX_REPLICAS_KEY, "")
                if cap.isdigit() and desired < int(cap):
                    result = await _auto("scale_replicas", f"{namespace}/{deployment}", steps, remediations,
                                         lambda dry: rem.scale_replicas(deployment=deployment, namespace=namespace, replicas=desired + 1,
                                                                        kind=kind.lower(), dry_run=dry))
                    if result and result.success:
                        _proposal.set(None)
                        healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
                        steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
                        blocked = None if healthy else await _pods_blocked(deployment, namespace, kind)
                        if not blocked:
                            await rem.remember_scale_up(deployment, namespace, desired, desired + 1)      # the watcher scales it back
                        if healthy:
                            return (L1Resolution.RESOLVED, Severity.P2,
                                    f"Overloaded (CPU at its limit). Scaled {desired} -> {desired + 1} replicas. {msg}", evidence)
                        if blocked:
                            await _auto("revert_scale_replicas", f"{namespace}/{deployment}", steps, remediations,
                                        lambda dry: rem.scale_replicas(deployment=deployment, namespace=namespace, replicas=desired,
                                                                       kind=kind.lower(), dry_run=dry), budgeted=False)
                        return (L1Resolution.ESCALATED, Severity.P2,
                                f"Overloaded: CPU at its limit in {', '.join(pegged)}. "
                                + (f"There's no room for another replica ({blocked}), so L1 scaled back to {desired}." if blocked
                                   else f"Scaled to {desired + 1} replicas, but it still isn't healthy."), evidence)
            steps.append(_step("check_saturation", f"CPU at its limit in {', '.join(pegged)}. Overloaded, not hung.",
                               "needs_human"))
            return (L1Resolution.NEEDS_HUMAN, Severity.P2,
                    f"Not Ready for {hung_for / 60:.0f} min with CPU pegged at its limit ({', '.join(pegged)}). It's "
                    "overloaded, so a restart would only buy minutes. "
                    + ("Its HPA is managing replicas. Check whether it's at maxReplicas." if has_hpa
                       else "Approve scaling up by one replica, or raise the CPU limit." if can_scale
                       else "Scale it out or raise its CPU limit."), evidence)
        steps.append(_step("classify_probe", f"Was Ready, now hung for {hung_for / 60:.1f} min. Restarting.", "pass"))
        result = await _auto("restart_pod", f"{namespace}/{deployment}", steps, remediations,
                             lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True))
        if result and result.success:
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            if healthy:
                return L1Resolution.RESOLVED, Severity.P2, f"Hung pod (not Ready for {hung_for / 60:.0f} min) restarted. {msg}", evidence

    steps.append(_step("verify_ready", f"Pod still not Ready ({hung_for / 60:.1f} min).", "escalate"))
    return (L1Resolution.ESCALATED, Severity.P2,
            f"Pod stuck not-Ready for {hung_for / 60:.0f} min"
            + (" and a restart didn't fix it" if remediations else "") + ". Probe configuration or app health needs review.",
            evidence)


async def _handle_container_creating(
    pod: str,
    namespace: str,
    deployment: Optional[str],
    kind: str,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """
    Stuck ContainerCreating:
      - volume Multi-Attach held by a pod on a LOST node -> force-delete that pod to free it;
      - a referenced ConfigMap/Secret volume is missing -> escalate naming it;
      - pod sandbox / CNI failure -> restart once (it may land on a healthy node);
      - anything else (slow pull, attach still in progress) -> escalate with the evidence.
    """
    d = await obs.diagnose_stuck_container_creating(pod, namespace)
    steps.append(_step("diagnose_container_creating", d.summary[:300], "pass"))
    text = " ".join(e.message for e in d.adverse_events)
    evidence = {"stuck_seconds": round(d.stuck_seconds), "likely_cause": d.likely_cause,
                "events": [e.model_dump() for e in d.adverse_events[:5]]}

    m = re.search(r'Multi-Attach error for volume "([^"]+)"', text)
    if m:
        holders = [h for h in await obs.pods_using_pv(m.group(1)) if h["name"] != pod]
        lost = []
        for h in holders:
            node = await obs.get_node_state(h["node"])
            if node["ready"] is False and node["not_ready_s"] >= NODE_LOST_AFTER_S:
                lost.append(h)
        evidence["volume"], evidence["holders"] = m.group(1), holders
        if lost and deployment:
            for h in lost:
                await _auto("delete_stuck_pod", f"{namespace}/{deployment}", steps, remediations,
                            lambda dry, h=h: rem.delete_stuck_pod(h["name"], h["namespace"], dry_run=dry, force=True))
            if remediations and all(r.success for r in remediations):
                healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=240)
                steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
                if healthy:
                    return (L1Resolution.RESOLVED, Severity.P2,
                            f"Volume {m.group(1)} was held by {', '.join(h['name'] for h in lost)} on a lost node. "
                            f"force-deleted it so the volume could move. {msg}", evidence)
        # The old pod of this very rollout: it won't stop until the new one is Ready, and that one waits for the volume.
        if (deployment and kind == "Deployment" and holders and not lost and not any(h["deleting"] for h in holders)
                and all([await obs.resolve_owning_workload(h["name"], h["namespace"]) == (kind, deployment) for h in holders])
                and (await obs.get_deployment_conditions(deployment, namespace)).replicas_desired == 1):
            if obs.allows(await _opt_ins(kind, deployment, namespace), "recreate"):
                result = await _auto("use_recreate_strategy", f"{namespace}/{deployment}", steps, remediations,
                                     lambda dry: rem.use_recreate_strategy(deployment, namespace, dry_run=dry))
                if result and result.success:
                    healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=300)
                    steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
                    if healthy:
                        return (L1Resolution.RESOLVED, Severity.P2,
                                f"The rollout was stuck: its old pod held volume {m.group(1)}. {result.message} {msg}", evidence)
            return (L1Resolution.ESCALATED, Severity.P1,
                    f"Rollout stuck: the old pod {holders[0]['name']} holds volume {m.group(1)}, and won't stop until the new one is Ready. "
                    "Set the Deployment's strategy to Recreate" + (" (L1 tried: see the steps)." if remediations
                    else f". L1 does it itself if the Deployment has {obs.ALLOW_KEY}: recreate."), evidence)
        return (L1Resolution.ESCALATED, Severity.P1,
                f"Volume {m.group(1)} is still attached elsewhere ({', '.join(h['name'] + ' on ' + str(h['node']) for h in holders) or 'unknown holder'})"
                + ("; its node isn't lost, so L1 won't force it" if holders and not lost else "")
                + ". The pod can't start until the volume detaches.", evidence)

    check = await obs.diagnose_container_config_error(pod, namespace)
    secrets = _secrets_named(text) | {r.split("/", 1)[1] for r in check.missing_refs if r.startswith("secret/")}
    if await _sync_secrets(secrets, namespace, deployment, steps, remediations):
        healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)      # the kubelet retries the mount
        steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
        if healthy:
            return L1Resolution.RESOLVED, Severity.P2, f"Secret {', '.join(sorted(secrets))} was missing. Synced it from External Secrets. {msg}", evidence
    if check.missing_refs:
        steps.append(_step("check_config_refs", check.summary, "escalate"))
        return (L1Resolution.ESCALATED, Severity.P2,
                f"Stuck ContainerCreating: missing {', '.join(check.missing_refs)} in namespace {namespace}. "
                "Create it (or fix the reference) and the pod starts on its own.", evidence)

    if d.likely_cause == "cni" and deployment:
        result = await _auto("restart_pod", f"{namespace}/{deployment}", steps, remediations,
                             lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True))
        if result and result.success:
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            if healthy:
                return L1Resolution.RESOLVED, Severity.P2, f"Pod network setup failed; restarted it. {msg}", evidence

    return (L1Resolution.ESCALATED, Severity.P2,
            f"Stuck ContainerCreating for {d.stuck_seconds / 60:.0f} min. {d.summary}", evidence)


async def _handle_evicted(
    pod: str,
    namespace: str,
    deployment: Optional[str],
    kind: str,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """
    Pods the kubelet ended: evicted, node shutdown, refused at admission. A workload's pods never
    end up Failed by crashing (they restart), so this is always about the node.
    Evicted pods: a controller already replaced them, so with remediation on
    (`deployment` passed) the stale Failed pod object is deleted. This is
    cleanup, not a fix. Nothing is running in it. So it doesn't spend the
    remediation budget. A bare pod is simply gone and is escalated. Other than
    after an eviction, the replacement is checked too: a node that keeps refusing
    pods would otherwise look fixed each time.
    """
    owner = await obs.resolve_owning_workload(pod, namespace)
    pressure = await obs.check_pod_node_pressure(pod, namespace)
    evidence = {"node": status.node, "owner": owner, "node_pressure": pressure.model_dump()}
    evicted = status.reason == "Evicted"
    what = (f"Pod was evicted from {status.node or 'its node'} ({pressure.summary})" if evicted
            else f"Node {status.node or '?'} ended the pod ({status.reason or 'no reason given'})")
    if owner:
        steps.append(_step("check_owner", f"Owned by {owner[0]}/{owner[1]}. The controller has already replaced it.", "pass"))
        if not deployment:
            return (L1Resolution.RESOLVED, Severity.P3,
                    f"{what}. {owner[0]}/{owner[1]} already replaced it; "
                    "the failed pod object is left for cleanup (remediation is off).", evidence)
        result = await _auto("delete_failed_pod", f"{namespace}/{deployment}", steps, remediations,
                             lambda dry: rem.delete_failed_pod(pod, namespace, dry_run=dry), budgeted=False)
        if not evicted and result and result.success:
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=120)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            if not healthy:
                return (L1Resolution.ESCALATED, Severity.P2,
                        f"{what}. The stale pod was cleaned up, but its replacement isn't healthy. {msg}", evidence)
        return (L1Resolution.RESOLVED, Severity.P3,
                f"{what}. {owner[0]}/{owner[1]} already replaced it"
                + ("; the stale pod object was cleaned up." if result and result.success
                   else f"; cleanup {_skip_reason('delete_failed_pod') if result is None else 'failed: ' + result.message}"),
                evidence)
    steps.append(_step("check_owner", "No controller owns this pod. It will not be recreated.", "escalate"))
    return (
        L1Resolution.ESCALATED, Severity.P2,
        f"{what}. It's a bare pod and will not come back. Recreate it or put it under a controller.",
        evidence,
    )


# Log lines that mean "the thing I depend on isn't reachable". Restarting the
# waiting pod won't help, the dependency's owner needs to know.
_DEPENDENCY_PATTERNS = (
    "connection refused", "no such host", "could not resolve", "name or service not known",
    "temporary failure in name resolution", "i/o timeout", "timed out", "network is unreachable",
)


async def _handle_init_failure(
    pod: str,
    namespace: str,
    deployment: Optional[str],
    kind: str,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """Init container failing: broken image -> escalate; waiting on a dependency -> escalate to its owner; else restart once."""
    d = await obs.diagnose_init_container_crash(pod, namespace)
    steps.append(_step("diagnose_init_container", d.summary[:300], "pass"))
    logs = d.previous_logs[-30:]
    evidence = {"exit_code": d.exit_code, "reason": d.kill_reason, "restarts": d.restart_count,
                "previous_logs": logs[-15:], "events": [e.model_dump() for e in d.recent_events[:5]]}

    if d.exit_code in (126, 127):
        steps.append(_step("classify_exit_code", f"Exit {d.exit_code}. Init container image/entrypoint is broken.", "escalate"))
        return (L1Resolution.ESCALATED, Severity.P1,
                f"Init container exits {d.exit_code} (entrypoint {'not found' if d.exit_code == 127 else 'not executable'}). "
                "The image is broken. Fix it and redeploy.", evidence)

    text = " ".join(logs).lower()
    dependency = next((p for p in _DEPENDENCY_PATTERNS if p in text), None)
    if dependency:
        steps.append(_step("check_dependency", f"Logs show '{dependency}'. Waiting on an unreachable dependency; not restarting.", "escalate"))
        return (L1Resolution.ESCALATED, Severity.P2,
                f"Init container is blocked on a dependency ('{dependency}' in its logs), so restarting won't help. "
                f"check the service it waits for. Last lines: {' | '.join(logs[-3:])}", evidence)

    if deployment:
        result = await _auto("restart_pod", f"{namespace}/{deployment}", steps, remediations,
                             lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True))
        if result and result.success:
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            if healthy:
                return L1Resolution.RESOLVED, Severity.P3, f"Init container failure cleared after a restart. {msg}", evidence

    return (L1Resolution.ESCALATED, Severity.P2,
            f"Init container failing (exit {d.exit_code}, {d.kill_reason or 'unknown reason'}). "
            f"{'restart did not help' if remediations else 'not restarted (no owning workload or budget spent)'}. "
            f"Last lines: {' | '.join(logs[-3:])}", evidence)


async def _handle_config_error(
    pod: str,
    namespace: str,
    deployment: Optional[str],
    kind: str,
    failure_class: FailureClass,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """
    CreateContainerConfigError: if every referenced ConfigMap/Secret exists now,
    it was a startup race -> restart. Missing objects or keys need a human:
    escalate naming exactly what's missing. CreateContainerError is a spec/
    runtime problem and is always escalated with the kubelet's message.
    """
    check = await obs.diagnose_container_config_error(pod, namespace)
    detail = "; ".join(cs.waiting.message for cs in status.init_container_statuses + status.container_statuses
                       if cs.waiting and cs.waiting.message)[:500]
    missing_key = "key" in detail.lower()        # e.g. couldn't find key DB_URL in ConfigMap prod/app
    steps.append(_step("check_config_refs", f"{check.summary}{f' Kubelet: {detail}' if detail else ''}",
                       "pass" if check.all_present and not missing_key else "escalate"))
    evidence = {"missing_refs": check.missing_refs, "present_refs": check.present_refs, "kubelet_message": detail}

    secrets = _secrets_named(detail) | {r.split("/", 1)[1] for r in check.missing_refs if r.startswith("secret/")}
    if await _sync_secrets(secrets, namespace, deployment, steps, remediations):
        healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=120)      # the kubelet retries by itself
        steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
        if healthy:
            return (L1Resolution.RESOLVED, Severity.P2,
                    f"Secret {', '.join(sorted(secrets))} was missing or incomplete. Synced it from External Secrets. {msg}", evidence)

    race = failure_class == FailureClass.CONFIG_ERROR and check.all_present and not missing_key
    if race and deployment:
        result = await _auto("restart_pod", f"{namespace}/{deployment}", steps, remediations,
                             lambda dry: rem.restart_pod(pod=pod, namespace=namespace, dry_run=dry, require_not_ready=True))
        if result and result.success:
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=120)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            if healthy:
                return (L1Resolution.RESOLVED, Severity.P3,
                        f"CreateContainerConfigError was a startup race. Every referenced ConfigMap/Secret exists now. Restarted. {msg}",
                        evidence)

    if check.missing_refs:
        why = (f"missing {', '.join(check.missing_refs)} in namespace {namespace}. Create it (or fix the reference) "
               "and the pod starts on its own. Kubelet keeps retrying.")
    elif missing_key:
        why = f"a referenced key is missing. {detail}"
    else:
        why = detail or check.summary
    return L1Resolution.ESCALATED, Severity.P2, f"{failure_class.value}: {why}", evidence


async def _handle_stuck_terminating(
    pod: str,
    namespace: str,
    deployment: Optional[str],
    kind: str,
    steps: list[RunbookStep],
    remediations: list[RemediationResult],
    status: PodStatus,
) -> tuple[L1Resolution, Severity, str, dict]:
    """
    Stuck Terminating. If its node is gone or NotReady ≥ NODE_LOST_AFTER_S, the
    kubelet that would finish the deletion is dead. The documented fix is a force
    delete (a StatefulSet can't recreate the pod until then). Otherwise something
    on a live node is hanging shutdown, or finalizers block it: escalate.
    """
    stuck_for = time.time() - _ts(status.deletion_timestamp)
    node = await obs.get_node_state(status.node)
    evidence = {
        "phase": status.phase.value, "conditions": status.conditions,
        "deletion_timestamp": status.deletion_timestamp, "minutes_past_deadline": round(stuck_for / 60, 1),
        "node": status.node, "node_state": node, "finalizers": status.finalizers,
    }
    steps.append(_step("detect_stuck_terminating",
                       f"Stuck Terminating, {stuck_for / 60:.0f} min past its deletion deadline; node {status.node}: "
                       f"{'Ready' if node['ready'] else 'gone' if not node['exists'] else 'NotReady'}.", "pass"))

    if status.finalizers:
        steps.append(_step("check_finalizers", f"Finalizers {status.finalizers} block deletion.", "needs_human"))
        return (L1Resolution.NEEDS_HUMAN, Severity.P2,
                f"Pod stuck Terminating. Finalizers {', '.join(status.finalizers)} block deletion (force-delete won't "
                "remove them). The controller that owns them must finish, or remove them deliberately.", evidence)

    node_lost = node["ready"] is False and node["not_ready_s"] >= NODE_LOST_AFTER_S
    if node_lost and deployment:
        result = await _auto("delete_stuck_pod", f"{namespace}/{deployment}", steps, remediations,
                             lambda dry: rem.delete_stuck_pod(pod, namespace, dry_run=dry, force=True))
        if result and result.success:
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=240)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            if healthy:
                return (L1Resolution.RESOLVED, Severity.P2,
                        f"Pod was stuck Terminating on lost node {status.node}. Force-deleted so it could be "
                        f"recreated elsewhere. {msg}", evidence)
        return (L1Resolution.ESCALATED, Severity.P1,
                f"Pod stuck Terminating on lost node {status.node}; "
                + ("force-deleted it but the replacement isn't healthy yet." if result and result.success
                   else f"force delete {_skip_reason('delete_stuck_pod') if result is None else 'failed: ' + result.message}."), evidence)

    # Opt-in: the app hangs on shutdown. Never with a volume (two writers) or for a StatefulSet (two pods with one identity).
    if (node["ready"] and deployment and kind == "Deployment" and obs.allows(await _opt_ins(kind, deployment, namespace), "force-delete")
            and await obs.pod_claims(pod, namespace) == []):
        result = await _auto("delete_stuck_pod", f"{namespace}/{deployment}", steps, remediations,
                             lambda dry: rem.delete_stuck_pod(pod, namespace, dry_run=dry, force=True))
        if result and result.success:
            healthy, msg = await rem.verify_workload_healthy(kind, deployment, namespace, timeout_s=180)
            steps.append(_step("verify_workload_healthy", msg, "pass" if healthy else "fail"))
            return (L1Resolution.RESOLVED if healthy else L1Resolution.ESCALATED, Severity.P3,
                    f"Pod hung while shutting down on {status.node}, so L1 force-deleted it (the workload allows that). "
                    f"Its process may still be running on the node. {msg}", evidence)

    why = ("its node is Ready. The app or runtime is hanging shutdown" if node["ready"]
           else f"its node {status.node} is lost, but auto-remediation is off for this pod" if node_lost
           else f"node state unknown ({node['reason']})" if node["ready"] is None
           else f"node {status.node} has been NotReady {node['not_ready_s'] / 60:.0f} min. Not yet treated as lost")
    steps.append(_step("classify_terminating", why[0].upper() + why[1:] + ".", "needs_human"))
    return (L1Resolution.NEEDS_HUMAN, Severity.P2 if node_lost else Severity.P3,
            f"Pod stuck Terminating. {why}. "
            f"Force-delete needs approval: kubectl delete pod {pod} -n {namespace} --force --grace-period=0",
            evidence)


# ---------------------------------------------------------------------------
# Main L1 runbook
# ---------------------------------------------------------------------------

async def run_l1_runbook(
    pod: str,
    namespace: str = "default",
    deployment: Optional[str] = None,
    api_key: Optional[str] = None,
    kind: str = "Deployment",
    scope_reason: Optional[str] = None,
) -> RunbookResult:
    """_run_l1_runbook(), then hand escalations to the L2 queue (and close its tickets once L1 resolves them)."""
    result = await _run_l1_runbook(pod, namespace, deployment, api_key, kind, scope_reason)
    if result.failure_class == FailureClass.POD_GONE.value:
        return result           # says nothing about its workload, so don't close that workload's tickets
    if result.resolution != L1Resolution.RESOLVED or l2.has_open(namespace):
        workload = (kind, deployment) if deployment else await obs.resolve_owning_workload(pod, namespace)
        l2.record(result, workload)
    return result


async def _run_l1_runbook(
    pod: str,
    namespace: str = "default",
    deployment: Optional[str] = None,
    api_key: Optional[str] = None,
    kind: str = "Deployment",
    scope_reason: Optional[str] = None,
) -> RunbookResult:
    """
    Execute the full L1 troubleshooting decision tree for a Kubernetes pod.

    Args:
        pod:        Pod name to investigate and remediate
        namespace:  Kubernetes namespace
        deployment: Owning workload name (enables restart, memory patch, rollout
                    restart; bad-deploy rollback for Deployments). If not provided,
                    workload-level remediations are skipped.
        kind:       Owning workload kind. Deployment, StatefulSet or DaemonSet.
        scope_reason: Why auto-remediation is off for this pod (excluded namespace,
                    opt-out label). Diagnose only, and the reason is recorded.
        api_key:    Anthropic API key for escalation packet L2 guidance generation.
                    Falls back to ANTHROPIC_API_KEY env var.

    Returns:
        RunbookResult with resolution, all steps taken, remediations attempted,
        and (if escalated) a fully populated EscalationPacket.
    """
    _reset_steps()
    t0 = time.monotonic()
    steps: list[RunbookStep] = []
    remediations: list[RemediationResult] = []

    # ── Step 0: Observe current state ────────────────────────────────────────
    status = await obs.get_pod_status(pod, namespace)
    steps.append(_step(
        "get_pod_status",
        f"phase={status.phase.value}, ready={status.ready}, "
        f"restarts={status.total_restarts}, hint={status.failure_hint}",
        "pass",
    ))

    # ── Gate: is it already healthy? ─────────────────────────────────────────
    if status.phase == PodPhase.SUCCEEDED:
        return RunbookResult(
            pod=pod, namespace=namespace,
            resolution=L1Resolution.RESOLVED,
            severity=Severity.P3,
            failure_class=FailureClass.HEALTHY.value,
            steps=steps, remediations=[],
            resolved_in_s=round(time.monotonic() - t0, 2),
            summary="Pod completed successfully. No action needed.",
        )

    # Deleted (rolled over, cleaned up) before L1 got to it, or a mistyped name.
    if obs.pod_gone(status):
        return RunbookResult(
            pod=pod, namespace=namespace,
            resolution=L1Resolution.RESOLVED,
            severity=Severity.P3,
            failure_class=FailureClass.POD_GONE.value,
            steps=steps, remediations=[],
            resolved_in_s=round(time.monotonic() - t0, 2),
            summary=f"Pod {pod} doesn't exist in {namespace} (any more). Nothing to diagnose.",
        )

    if status.phase == PodPhase.RUNNING and status.ready and not status.deletion_timestamp:
        return RunbookResult(
            pod=pod, namespace=namespace,
            resolution=L1Resolution.RESOLVED,
            severity=Severity.P3,
            failure_class=FailureClass.HEALTHY.value,
            steps=steps, remediations=[],
            resolved_in_s=round(time.monotonic() - t0, 2),
            summary="Pod is healthy and ready. No action needed.",
        )

    # ── Classify failure mode ─────────────────────────────────────────────────
    failure_class = FailureClass.UNKNOWN
    waiting_reason = ""
    config_classes = {"CreateContainerConfigError": FailureClass.CONFIG_ERROR,
                      "CreateContainerError": FailureClass.CREATE_ERROR, "RunContainerError": FailureClass.CREATE_ERROR}
    is_pull = lambda reason: "ImagePull" in reason or reason in ("InvalidImageName", "ErrImageNeverPull")

    # Init containers first: while one fails, the pod sits in Pending/PodInitializing
    # and the main containers show nothing useful.
    for cs in status.init_container_statuses:
        reason = cs.waiting.reason if cs.waiting else None
        waiting_reason = reason or waiting_reason
        if reason and is_pull(reason):
            failure_class = FailureClass.IMAGE_PULL
        elif reason in config_classes:
            failure_class = config_classes[reason]
        elif reason == "CrashLoopBackOff" or (cs.terminated and cs.terminated.exit_code != 0):
            failure_class = FailureClass.INIT_FAILURE

    if failure_class == FailureClass.UNKNOWN:
        for cs in status.container_statuses:
            if cs.ready:
                continue            # a healthy sidecar's old crash isn't this failure
            if cs.waiting and cs.waiting.reason:
                waiting_reason = cs.waiting.reason
            # Right after a crash the container is "terminated" (not yet CrashLoopBackOff),
            # and the reason is in its CURRENT state, not last_state.
            if "OOMKilled" in ((cs.last_state and cs.last_state.reason), (cs.terminated and cs.terminated.reason)):
                failure_class = FailureClass.OOM_KILLED
            elif (cs.waiting and cs.waiting.reason == "CrashLoopBackOff") or (cs.terminated and cs.terminated.exit_code != 0):
                failure_class = FailureClass.CRASH_LOOP
            elif cs.waiting and is_pull(cs.waiting.reason or ""):
                failure_class = FailureClass.IMAGE_PULL
            elif cs.waiting and cs.waiting.reason in config_classes:
                failure_class = config_classes[cs.waiting.reason]
            elif cs.waiting and cs.waiting.reason == "ContainerCreating":
                failure_class = FailureClass.CONTAINER_CREATING

    # Phase only decides when no container-level cause was found: image-pull and
    # config-error pods are ALSO phase Pending, and must not be treated as scheduling.
    if status.phase == PodPhase.FAILED and status.reason == "Evicted":
        failure_class = FailureClass.EVICTED
    elif status.phase == PodPhase.FAILED and (status.reason or deployment):
        failure_class = FailureClass.POD_FAILED
    elif status.phase == PodPhase.PENDING and failure_class == FailureClass.UNKNOWN:
        failure_class = FailureClass.PENDING_SCHEDULE
    elif status.phase == PodPhase.RUNNING and not status.ready and failure_class == FailureClass.UNKNOWN:
        failure_class = FailureClass.PROBE_FAILURE

    steps.append(_step(
        "classify_failure",
        f"failure_class={failure_class.value}, waiting_reason='{waiting_reason}'",
        "pass",
    ))

    # ── GitOps: spec changes on Argo CD / Flux workloads belong in Git ────────
    manager = None
    if deployment and not scope_reason:
        try:
            manager = await obs.get_gitops_manager(kind, deployment, namespace, strict=True)
        except obs.Unreadable as e:
            scope_reason = str(e)
    _gitops.set(manager)

    # ── Scope: excluded namespaces / opted-out objects are diagnosed, never fixed ──
    if scope_reason:
        steps.append(_step("check_scope", f"Auto-remediation is off: {scope_reason}. Diagnosing only.", "pass"))
        deployment = None

    if manager:
        steps.append(_step("check_gitops", f"{kind}/{deployment} is managed by {manager}. Pod-level fixes only; "
                                           "spec changes are escalated to be made in Git.", "pass"))

    try:
        # ── Bad deploy: roll back before trying anything pod-level ────────────────
        rolled_back = None if status.deletion_timestamp else await _wait_out(pod, namespace, failure_class, status, steps)
        if deployment and not status.deletion_timestamp and not rolled_back:
            rolled_back = await _try_rollback(pod, namespace, deployment, status, steps, remediations, kind)

        # ── Stuck Terminating (deletionTimestamp set; Kubernetes has no "Terminating" reason) ──
        if status.deletion_timestamp:
            resolution, severity, summary, evidence = await _handle_stuck_terminating(
                pod, namespace, deployment, kind, steps, remediations, status
            )

        elif rolled_back:
            resolution, severity, summary, evidence = rolled_back

        # ── Evicted (node pressure) ───────────────────────────────────────────────
        elif failure_class in (FailureClass.EVICTED, FailureClass.POD_FAILED):
            resolution, severity, summary, evidence = await _handle_evicted(
                pod, namespace, deployment, kind, steps, remediations, status
            )

        # ── Init container failing ────────────────────────────────────────────────
        elif failure_class == FailureClass.INIT_FAILURE:
            resolution, severity, summary, evidence = await _handle_init_failure(
                pod, namespace, deployment, kind, steps, remediations, status
            )

        # ── CreateContainerConfigError / CreateContainerError ────────────────────
        elif failure_class in (FailureClass.CONFIG_ERROR, FailureClass.CREATE_ERROR):
            resolution, severity, summary, evidence = await _handle_config_error(
                pod, namespace, deployment, kind, failure_class, steps, remediations, status
            )

        # ── CrashLoopBackOff / OOMKilled ─────────────────────────────────────────
        elif failure_class in (FailureClass.CRASH_LOOP, FailureClass.OOM_KILLED):
            resolution, severity, summary, evidence = await _handle_crash_loop(
                pod, namespace, deployment, kind, steps, remediations, status
            )

        # ── ImagePullBackOff ──────────────────────────────────────────────────────
        elif failure_class == FailureClass.IMAGE_PULL:
            resolution, severity, summary, evidence = await _handle_image_pull(
                pod, namespace, deployment, kind, steps, remediations, status
            )

        # ── Pending / scheduling failure ─────────────────────────────────────────
        elif failure_class == FailureClass.PENDING_SCHEDULE:
            resolution, severity, summary, evidence = await _handle_pending(
                pod, namespace, steps, status
            )

        # ── Probe failure (running, not ready) ────────────────────────────────────
        elif failure_class == FailureClass.PROBE_FAILURE:
            resolution, severity, summary, evidence = await _handle_probe_failure(
                pod, namespace, deployment, kind, steps, remediations, status
            )

        # ── Stuck ContainerCreating ───────────────────────────────────────────────
        elif failure_class == FailureClass.CONTAINER_CREATING:
            resolution, severity, summary, evidence = await _handle_container_creating(
                pod, namespace, deployment, kind, steps, remediations, status
            )

        # ── Unknown / catch-all ──────────────────────────────────────────────────
        else:
            events = await obs.get_namespace_events(namespace, warnings_only=True, limit=10)
            steps.append(_step(
                "collect_events",
                f"{len(events)} namespace warning events",
                "escalate",
            ))
            evidence = {
                "pod_phase": status.phase.value,
                "container_statuses": [cs.model_dump() for cs in status.container_statuses],
                "events": [e.model_dump() for e in events[:5]],
            }
            resolution = L1Resolution.ESCALATED
            severity   = Severity.P2
            summary    = f"Unknown failure pattern (phase={status.phase.value}). L1 cannot classify. Escalating."
    except _ShadowStop as stop:
        r = stop.result
        return RunbookResult(
            pod=pod, namespace=namespace,
            resolution=L1Resolution.PROPOSED, severity=Severity.P3,
            failure_class=failure_class.value,
            steps=steps, remediations=remediations,
            resolved_in_s=round(time.monotonic() - t0, 2),
            proposed_fix=_proposal.get(),
            summary=(f"Shadow mode. {failure_class.value}: L1 would have run {r.action} on {r.target}. "
                     f"Dry-run {'OK' if r.success else 'FAILED'}: {r.message}"),
        )

    if scope_reason:
        summary = f"Diagnose only. Auto-remediation is off ({scope_reason}). {summary}"

    # ── Build escalation packet if needed ────────────────────────────────────
    escalation_packet = None
    if resolution in (L1Resolution.ESCALATED, L1Resolution.NEEDS_HUMAN):
        escalation_packet = await _build_escalation_packet(
            pod=pod,
            namespace=namespace,
            severity=severity,
            failure_class=failure_class.value,
            summary=summary,
            steps=steps,
            remediations=remediations,
            status=status,
            evidence=evidence,
            api_key=api_key,
        )

    return RunbookResult(
        pod=pod,
        namespace=namespace,
        resolution=resolution,
        severity=severity,
        failure_class=failure_class.value,
        steps=steps,
        remediations=remediations,
        escalation_packet=escalation_packet,
        resolved_in_s=round(time.monotonic() - t0, 2),
        summary=summary,
        proposed_fix=_proposal.get(),
    )


# ---------------------------------------------------------------------------
# Workload-level runbook. Failures with no failing pod to look at
# ---------------------------------------------------------------------------

async def run_workload_runbook(
    kind: str,
    name: str,
    namespace: str,
    problem: str,
    remediate: bool = True,
    scope_reason: Optional[str] = None,
    api_key: Optional[str] = None,
) -> RunbookResult:
    """
    A workload whose pods can't even be created (ResourceQuota, admission webhook,
    Pod Security) or whose rollout is stuck. The pod watcher never sees these.
    A recent bad revision is rolled back (same rules as the pod path); otherwise
    escalate, naming the exhausted quota when that's the cause.
    """
    _reset_steps()
    t0 = time.monotonic()
    steps: list[RunbookStep] = []
    remediations: list[RemediationResult] = []
    steps.append(_step("detect_workload_problem", f"{kind}/{name}: {problem}", "pass"))
    manager = None
    if remediate and not scope_reason:
        try:
            manager = await obs.get_gitops_manager(kind, name, namespace, strict=True)
        except obs.Unreadable as e:
            scope_reason = str(e)
    _gitops.set(manager)
    if scope_reason:
        steps.append(_step("check_scope", f"Auto-remediation is off: {scope_reason}. Diagnosing only.", "pass"))
        remediate = False
    evidence: dict = {"problem": problem}
    failure_class = FailureClass.WORKLOAD_FAILURE

    try:
        if remediate:
            rolled_back = await _try_rollback(None, namespace, name, None, steps, remediations, kind)
            if rolled_back:
                resolution, severity, summary, evidence = rolled_back
                return RunbookResult(pod=name, namespace=namespace, resolution=resolution, severity=severity,
                                     failure_class=failure_class.value, steps=steps, remediations=remediations,
                                     resolved_in_s=round(time.monotonic() - t0, 2), summary=summary)
    except _ShadowStop as stop:
        r = stop.result
        return RunbookResult(pod=name, namespace=namespace, resolution=L1Resolution.PROPOSED, severity=Severity.P3,
                             failure_class=failure_class.value, steps=steps, remediations=remediations,
                             resolved_in_s=round(time.monotonic() - t0, 2),
                             summary=f"Shadow mode. {kind}/{name}: L1 would have run {r.action}. Dry-run: {r.message}")

    quota = await obs.get_resourcequota_status(namespace)
    evidence["quota"] = quota.model_dump()
    if quota.exceeded:
        steps.append(_step("check_quota", f"Quota exhausted: {', '.join(quota.exceeded)}", "escalate"))
    summary = (f"{kind}/{name} can't run all its pods: {problem}"
               + (f" Namespace quota exhausted: {', '.join(quota.exceeded)}." if quota.exceeded else ""))
    if scope_reason:
        summary = f"Diagnose only. Auto-remediation is off ({scope_reason}). {summary}"
    packet = await _build_escalation_packet(pod=name, namespace=namespace, severity=Severity.P2,
                                            failure_class=failure_class.value, summary=summary, steps=steps,
                                            remediations=remediations, status=None, evidence=evidence, api_key=api_key)
    return RunbookResult(pod=name, namespace=namespace, resolution=L1Resolution.ESCALATED, severity=Severity.P2,
                         failure_class=failure_class.value, steps=steps, remediations=remediations,
                         escalation_packet=packet, resolved_in_s=round(time.monotonic() - t0, 2), summary=summary)
