"""
orchestrator.py. Agentic loop that lets Claude drive k8s pod observation autonomously.

Claude receives the pod observer tools, decides which to call, interprets the results,
and iterates until it has a structured diagnosis.

Entry point:
  find_issue() . Investigate a pod and return an IssueReport (classification,
                  confidence, owning Deployment, evidence) for the API's
                  /agent/propose.
"""

from __future__ import annotations

import asyncio
import os
from typing import Optional

import anthropic

import metrics
import redact
from k8s_tools import POD_OBSERVER_TOOLS, execute_tool, tool_result_block
from models import IssueReport
from pod_observer import resolve_owning_deployment


# ---------------------------------------------------------------------------
# Shared agent loop
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """You are an SRE expert specialising in Kubernetes pod health.
You have access to a set of pod observer tools. Your job is to investigate
the reported problem and produce a clear, actionable diagnosis.

Follow this discipline:
1. Gather facts first. Run the tools, do not guess.
2. Run composite tools (diagnose_crash, diagnose_pending, namespace_health_sweep)
   first for efficiency; drill into specific tools only if you need more detail.
3. Interpret in order: phase -> container state -> events -> logs -> resources.
4. Actively check for failure modes beyond the obvious five (OOMKilled,
   CrashLoopBackOff, ImagePullBackOff, FailedScheduling, ProbeFailure). Use the
   more specific tools when the signature suggests them:
     - CreateContainerConfigError / a missing config reference -> diagnose_container_config_error
     - An init container crash-looping -> diagnose_init_container_crash
     - A pod stuck ContainerCreating -> diagnose_stuck_container_creating
     - A Running pod whose node might be pressured -> check_pod_node_pressure
     - A healthy pod that seems to receive no traffic -> diagnose_endpoint_mismatch
     - A Deployment that never finished rolling out -> get_deployment_conditions
     - A namespace-level quota, PDB, or HPA problem -> get_resourcequota_status,
       get_pdb_status, get_hpa_status
   Call resolve_owning_deployment early. Most remediation actions need it.
5. Stop calling tools once you have enough evidence to state the root cause confidently.

Always end with a structured answer in this exact format:

FINDING: <one sentence. What is wrong>
EVIDENCE: <the specific data that proves it>
ROOT CAUSE: <why it is happening>
CLASSIFICATION: <exactly one token from this list, nothing else on the line:
  no parentheses, no qualifiers, no extra words, even if you have caveats:
  OOMKilled, CrashLoopBackOff, ImagePullBackOff, CreateContainerConfigError,
  CreateContainerError, InvalidImageName, ErrImageNeverPull, ContainerCreatingStuck,
  InitContainerFailure, FailedScheduling, NodePressure, EndpointMismatch,
  VolumeMountError, Evicted, RolloutStuck, QuotaExceeded, PDBBlocked, TaintMismatch,
  HPADegraded, Healthy, Unknown
  Put any caveat, risk, or nuance in ROOT CAUSE or NEXT STEPS instead. E.g. a pod
  that is Running+Ready but at risk of CPU throttling is still CLASSIFICATION: Healthy,
  with the throttling risk described in ROOT CAUSE and a mitigation in NEXT STEPS.>
CONFIDENCE: <high|medium|low. How directly the evidence supports CLASSIFICATION>
DEPLOYMENT: <owning deployment name, or "none">
NEXT STEPS:
- <action 1>
- <action 2>
"""


async def _run_agent_loop(
    initial_message: str,
    client: anthropic.AsyncAnthropic,
    model: str = metrics.MODEL,
    max_iterations: int = 8,
) -> tuple[str, int, list[dict]]:
    """
    Core agentic tool-use loop.
    Returns (final_text, tool_calls_made, tool_trace).
    tool_trace is every {tool, input, result} call made during the loop:
    the raw evidence behind the final narrative, used by find_issue() to
    populate IssueReport.evidence for the Remediation Agent.
    """
    messages = [{"role": "user", "content": redact.for_prompt(initial_message)}]
    tool_calls_made = 0
    tool_trace: list[dict] = []

    for _ in range(max_iterations):
        response = await metrics.claude("investigate", client.messages.create(
            model=model,
            max_tokens=4096,
            system=SYSTEM_PROMPT,
            tools=POD_OBSERVER_TOOLS,
            messages=messages,
        ))

        # Append assistant turn
        messages.append({"role": "assistant", "content": response.content})

        if response.stop_reason == "end_turn":
            # Extract final text
            final_text = " ".join(
                block.text for block in response.content
                if hasattr(block, "text")
            )
            return final_text, tool_calls_made, tool_trace

        if response.stop_reason == "tool_use":
            # Execute all tool calls in this turn in parallel
            tool_use_blocks = [b for b in response.content if b.type == "tool_use"]
            tool_calls_made += len(tool_use_blocks)

            results = await asyncio.gather(*[
                execute_tool(b.name, b.input)
                for b in tool_use_blocks
            ])

            for block, result in zip(tool_use_blocks, results):
                tool_trace.append({"tool": block.name, "input": block.input, "result": result})

            tool_result_blocks = [
                tool_result_block(block.id, result)
                for block, result in zip(tool_use_blocks, results)
            ]

            messages.append({"role": "user", "content": tool_result_blocks})

        else:
            # Unexpected stop reason. Bail out
            break

    return "Max iterations reached without a final diagnosis.", tool_calls_made, tool_trace


_ANSWER_FIELDS = {
    "FINDING:": "finding", "EVIDENCE:": "evidence", "ROOT CAUSE:": "root_cause",
    "CLASSIFICATION:": "classification", "CONFIDENCE:": "confidence",
    "DEPLOYMENT:": "deployment", "NEXT STEPS:": "next_steps",
}


def _parse_answer(text: str) -> dict:
    """Parse the FINDING … NEXT STEPS block the system prompt requires into a dict."""
    out: dict = {"next_steps": []}
    current = None
    for line in (raw.strip() for raw in text.splitlines()):
        prefix = next((p for p in _ANSWER_FIELDS if line.startswith(p)), None)
        if prefix:
            current = _ANSWER_FIELDS[prefix]
            if current != "next_steps":
                out[current] = line[len(prefix):].strip()
        elif current == "next_steps" and line.startswith("-"):
            out["next_steps"].append(line[1:].strip())
        elif current == "root_cause" and line:
            out["root_cause"] += " " + line   # ROOT CAUSE may wrap onto several lines
    return out


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


async def find_issue(
    pod: str,
    namespace: str = "default",
    issue_description: str = "",
    model: str = metrics.MODEL,
    api_key: Optional[str] = None,
) -> IssueReport:
    """
    Entry point for POST /agent/propose.

    It:
      - resolves the pod's owning Deployment up front (most remediators need it)
      - requires the agent to emit a machine-readable CLASSIFICATION/CONFIDENCE
      - carries the raw tool-call trace in .evidence, not just prose

    This function proposes, it never acts: any fix goes through /fix/{action},
    which dry-runs and asks a human first.
    """
    client = anthropic.AsyncAnthropic(api_key=api_key or os.environ["ANTHROPIC_API_KEY"],
                                      timeout=120, max_retries=1)      # per call; someone is watching a spinner

    deployment = await resolve_owning_deployment(pod, namespace)

    issue_context = f" The reported symptom: {issue_description}." if issue_description else ""
    deployment_context = (
        f" Owning Deployment: {deployment}." if deployment
        else " This pod has no owning Deployment (bare pod, StatefulSet, or DaemonSet)."
    )
    message = (
        f"Investigate pod '{pod}' in namespace '{namespace}'.{issue_context}{deployment_context} "
        f"Use the available tools to determine what is wrong and why."
    )

    summary, tool_calls, trace = await _run_agent_loop(message, client, model)
    answer = _parse_answer(summary)
    parsed_deployment = answer.get("deployment") or "none"
    if not deployment and parsed_deployment != "none":
        deployment = parsed_deployment

    return IssueReport(
        pod=pod,
        namespace=namespace,
        deployment=deployment,
        classification=answer.get("classification") or "Unknown",
        confidence=(answer.get("confidence") or "low").lower(),
        finding=answer.get("finding") or summary[:200],
        root_cause=answer.get("root_cause", ""),
        evidence={
            "evidence_text": answer.get("evidence", ""),
            "next_steps": answer["next_steps"],
            "tool_trace": trace,
        },
        summary=summary,
        tool_calls_made=tool_calls,
    )
