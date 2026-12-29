"""
redact.py. Scrub everything before it is sent to Claude (the Anthropic API).

Pod logs, events and describe output routinely contain credentials and personal
data. Every outbound payload goes through one of:

    scrub(obj)                  Dict/list tool results and evidence
    for_prompt(text, withhold). A finished prompt string

Both mask secrets (tokens, passwords, keys, credentials in URLs, JWTs, private
keys, provider API keys), email addresses and card numbers. With
CLAUDE_SEND_LOGS=false, log content is withheld entirely: log fields are
replaced with a marker, and the same log lines are removed wherever else they
appear (e.g. a summary quoting "Last log lines: …").

Redaction is pattern-based: it catches common formats, not every possible
secret. Keep CLAUDE_SEND_LOGS=false where logs may carry sensitive data.
"""

from __future__ import annotations

import os
import re
from typing import Any, Iterable

SEND_LOGS = os.environ.get("CLAUDE_SEND_LOGS", "true").lower() == "true"
WITHHELD = "[log content withheld. CLAUDE_SEND_LOGS=false]"
LOG_KEYS = {"previous_logs", "lines", "logs", "log_lines"}

_SECRET_WORDS = (r"password|passwd|pwd|secret|token|api[_-]?key|apikey|access[_-]?key|private[_-]?key"
                 r"|client[_-]?secret|credentials?|auth")

# (pattern, replacement). Applied in order; specific formats before the generic key=value rule.
# Repeats that start anywhere are bounded: unbounded, one 20 KB line without spaces (base64,
# minified JS) took 15 seconds, and the watcher stood still meanwhile.
_RULES: list[tuple[re.Pattern, str]] = [
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.S), "[REDACTED_PRIVATE_KEY]"),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"), "[REDACTED_JWT]"),
    (re.compile(r"\b(?:sk-(?:ant|proj|svcacct|admin)-[A-Za-z0-9_-]{16,}|sk-[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{30,}"
                r"|github_pat_[A-Za-z0-9_]{30,}"
                r"|xox[abposr]-[A-Za-z0-9-]{10,}|AIza[0-9A-Za-z_-]{35}|(?:sk|rk)_(?:live|test)_[0-9A-Za-z]{16,}"
                r"|(?:AKIA|ASIA)[0-9A-Z]{16})\b"), "[REDACTED_KEY]"),
    # scheme://user:password@host  -> keep user and host, drop the password (redis://:password@host has no user)
    (re.compile(r"\b([a-zA-Z][a-zA-Z0-9+.-]{0,30}://[^/\s:@]*):[^/\s@]+@"), r"\1:[REDACTED]@"),
    (re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\1 [REDACTED]"),
    # password=…, "api_key": "…", X-Auth-Token: …  -> keep the key name, mask the value
    (re.compile(r"""(?ix)
        (["']?[\w.-]{0,64}(?:""" + _SECRET_WORDS + r""")[\w.-]{0,64}\\{0,8}["']?\s*[:=]\s*)
        (?!\[(?:REDACTED|EMAIL|CARD))            # already masked by a more specific rule
        # \"…\" is JSON inside a JSON log line; a quote left open is a cut-off line
        (\\+".*?(?:\\+"|$)|"(?:\\.|[^"\\])*(?:"|$)|'[^']*'|[^\s,;&"'}\]]+)"""), r"\1[REDACTED]"),
    (re.compile(r"[\w.+-]{1,64}@[\w-]{1,63}(?:\.[\w-]{1,63}){0,8}\.[A-Za-z]{2,}\b"), "[EMAIL]"),
]
_CARD = re.compile(r"\b\d(?:[ -]?\d){12,18}\b")


def _luhn(digits: str) -> bool:
    total = 0
    for i, d in enumerate(reversed(digits)):
        n = int(d) * (2 if i % 2 else 1)
        total += n - 9 if n > 9 else n
    return total % 10 == 0


def redact(text: str) -> str:
    """Mask secrets, emails and card numbers in one string."""
    for pattern, repl in _RULES:
        text = pattern.sub(repl, text)
    return _CARD.sub(lambda m: "[CARD]" if _luhn(re.sub(r"\D", "", m.group())) else m.group(), text)


def _withhold(text: str, lines: Iterable[str]) -> str:
    for line in lines:
        if line.strip():
            text = text.replace(line, "[log line withheld]")
    return text


def log_lines(obj: Any, inside: bool = False) -> set[str]:
    """Every string that sits under a log field, anywhere in obj."""
    if isinstance(obj, dict):
        return set().union(*(log_lines(v, inside or k in LOG_KEYS) for k, v in obj.items())) if obj else set()
    if isinstance(obj, (list, tuple)):
        return set().union(*(log_lines(v, inside) for v in obj)) if obj else set()
    return {obj} if inside and isinstance(obj, str) else set()


def scrub(obj: Any) -> Any:
    """Redact a JSON-like structure before it leaves for Claude."""
    withheld = () if SEND_LOGS else sorted(log_lines(obj), key=len, reverse=True)

    def walk(o: Any) -> Any:
        if isinstance(o, dict):
            return {k: WITHHELD if not SEND_LOGS and k in LOG_KEYS else walk(v) for k, v in o.items()}
        if isinstance(o, (list, tuple)):
            return [walk(v) for v in o]
        if isinstance(o, str):
            return redact(_withhold(o, withheld))
        return o

    return walk(obj)


def for_prompt(text: str, withhold: Iterable[str] = ()) -> str:
    """Redact a finished prompt; with logs off, also remove the given log lines from it."""
    if not SEND_LOGS:
        text = _withhold(text, sorted(withhold, key=len, reverse=True))
    return redact(text)
