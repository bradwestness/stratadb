"""Convergent multi-reviewer audit-and-fix workflow for `run_workflow`.

Iterates parallel fresh read-only reviewers -> structured severity filter ->
single verifying fixer until no significant findings remain (or `max_rounds`).
"""

import asyncio
import json

# === GOLDEN ENGINE VERSION (synced from agent-config/skills/repo-setup/templates/review-loop) ===
GOLDEN_ENGINE_VERSION = "2.0.0"

# === REPO_CONFIG (customize per repository) ===================================================
REPO_CONFIG = {
    "project_name": "StrataDB",
    "default_angles": [
        "Durability, Crash Safety & Storage Corruption",
        "Concurrency, Lifecycle & State Races",
        "Determinism, Substrate Isolation & Protocol Invariants",
        "Security, Resource Bounds & Error Handling",
    ],
    "bug_scope_summary": (
        "real, concrete bugs, durability/crash-safety hazards, corruption risks, "
        "races, determinism/substrate-isolation violations, crashes/panics, or "
        "broken invariants"
    ),
    "critical_criteria": (
        "silent data loss/corruption, broken crash recovery or fencing "
        "(`I1`–`I9` / `OS1`–`OS12` / `LD1`–`LD5`), security bypass, panic in "
        "production path, or deterministic deadlock/hang"
    ),
    "high_criteria": (
        "realistic race condition, wrong error classification, resource/FD/disk "
        "leak, non-determinism in engine/sim crates, substrate boundary violation, "
        "or broken recovery/failover edge case"
    ),
    "fixer_invariants": (
        "Follow `AGENTS.md` strictly (workspace-wide `unsafe_code = \"forbid\"`, "
        "strict substrate crate isolation, deterministic engine/sim code with "
        "`BTreeMap` and `biased;` `tokio::select!`, typed `thiserror` errors in "
        "library crates, clean modular decomposition with "
        "`./scripts/check-code-quality.sh` for file size and cyclomatic complexity, deterministic "
        "flake-free tests)."
    ),
    "default_gates": [
        "./scripts/check-code-quality.sh",
        "cargo fmt && cargo fmt --check",
        "cargo clippy --workspace --all-targets -- -D warnings",
        'RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace --lib',
        "cargo test --workspace",
    ],
}

# === GOLDEN ENGINE (do not fork below unless updating the golden copy in agent-config) ========
DEFAULT_ANGLES = REPO_CONFIG["default_angles"]
DEFAULT_REVIEWER_TIMEOUT_SECS = 300
DEFAULT_FIXER_TIMEOUT_SECS = 900
DEFAULT_REVIEWER_RETRIES = 1
VALID_MODELS = ("inherit", "flash_lite", "flash", "pro")

SEVERITY_RANK = {"critical": 4, "high": 3, "medium": 2, "low": 1}

FINDINGS_SCHEMA = {
    "type": "object",
    "properties": {
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "id": {"type": "string"},
                    "severity": {
                        "type": "string",
                        "enum": ["critical", "high", "medium", "low"],
                    },
                    "file": {"type": "string"},
                    "lines": {"type": "string"},
                    "title": {"type": "string"},
                    "evidence": {"type": "string"},
                    "failure_scenario": {"type": "string"},
                    "suggested_fix": {"type": "string"},
                },
                "required": [
                    "id",
                    "severity",
                    "file",
                    "lines",
                    "title",
                    "evidence",
                    "failure_scenario",
                    "suggested_fix",
                ],
            },
        }
    },
    "required": ["findings"],
}

FIX_RESULT_SCHEMA = {
    "type": "object",
    "properties": {
        "fixed": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "title": {"type": "string"},
                    "files": {"type": "array", "items": {"type": "string"}},
                    "summary": {"type": "string"},
                    "regression_test": {"type": "string"},
                },
                "required": ["title", "files", "summary"],
            },
        },
        "rejected": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "title": {"type": "string"},
                    "file": {"type": "string"},
                    "reason": {"type": "string"},
                },
                "required": ["title", "file", "reason"],
            },
        },
        "deferred_low_severity": {"type": "array", "items": {"type": "string"}},
        "gates_passed": {"type": "boolean"},
        "gates_summary": {"type": "string"},
    },
    "required": ["fixed", "rejected", "gates_passed", "gates_summary"],
}


def normalize_scope(raw_scope):
    if isinstance(raw_scope, list):
        items = [str(x).strip() for x in raw_scope if str(x).strip()]
        if items:
            return "\n".join(f"- {item}" for item in items)
    text = str(raw_scope or "").strip()
    if not text:
        raise ValueError("args['scope'] is required (file list, directory, or subsystem)")
    return text


def build_reviewer_prompt(
    angle, scope_text, focus, round_num, min_severity, prior_fixes, prior_rejected
):
    project = REPO_CONFIG["project_name"]
    prior_fix_block = ""
    if prior_fixes:
        lines = [
            f"- {f['title']} ({', '.join(f.get('files', []))}): {f['summary']}"
            for f in prior_fixes[-12:]
        ]
        prior_fix_block = (
            "\n## Changes Applied in Earlier Rounds (audit these closely for regressions!)\n"
            + "\n".join(lines)
            + "\n"
        )

    rejected_block = ""
    if prior_rejected:
        lines = [
            f"- [{r['file']}] {r['title']} — rejected because: {r['reason']}"
            for r in prior_rejected[-16:]
        ]
        rejected_block = (
            "\n## Previously Verified Non-Issues (do NOT re-report unless you can concretely disprove the reason)\n"
            + "\n".join(lines)
            + "\n"
        )

    focus_block = f"\n## Specific Focus\n{focus}\n" if focus else ""

    return f"""You are an adversarial code reviewer for {project} conducting Round {round_num} from the angle: **{angle}**.

## Target Scope
{scope_text}
{focus_block}{prior_fix_block}{rejected_block}
## Rules
1. Read the actual source files (and any directly relevant callers/tests and `AGENTS.md`) before reporting anything.
2. Only report **{REPO_CONFIG["bug_scope_summary"]}** — never style nits, theoretical refactors, or speculative issues without a clear failure path.
3. Severity calibration:
   - `critical`: {REPO_CONFIG["critical_criteria"]}.
   - `high`: {REPO_CONFIG["high_criteria"]}.
   - `medium`: real edge-case bug with narrower blast radius.
   - `low`: minor polish or defensive hardening (will NOT trigger another loop round when min_severity is `{min_severity}`).
4. Every finding MUST cite exact file path, line range, concrete code evidence, a step-by-step failure scenario, and a minimal suggested fix.
5. If no real issues remain from your angle, return `{{"findings": []}}` — do NOT invent findings to fill the list.
6. Stay focused on the listed Target Scope files and their direct callers/tests — do not roam unrelated subsystems or read large swaths of the repository outside scope.
"""


def build_fixer_prompt(
    scope_text, focus, round_num, min_severity, significant_findings, gates_text
):
    project = REPO_CONFIG["project_name"]
    findings_json = json.dumps(significant_findings, indent=2)
    focus_block = f"\n## Specific Focus\n{focus}\n" if focus else ""
    return f"""You are the Fix & Verify engineer for Round {round_num} of a {project} convergent review loop.

## Target Scope
{scope_text}
{focus_block}
## Significant Findings Reported in Round {round_num} (severity >= {min_severity})
```json
{findings_json}
```

## Instructions
1. **Verify every finding directly in the codebase.** Deduplicate overlapping reports across angles.
2. **Reject false positives cleanly:** If a finding misreads the code or contradicts an intentional invariant, do NOT make churn edits; record it in `rejected` with the exact file and a concise factual reason.
3. **Fix every confirmed bug cleanly:**
   - {REPO_CONFIG["fixer_invariants"]}
   - Add or extend targeted unit/integration regression tests for each meaningful fix.
   - Do NOT commit, push, or restart services — leave verified edits in the working tree.
4. **Run verification gates before finishing:**
{gates_text}
5. Set `gates_passed: true` ONLY if every relevant gate exited with status 0. Summarize exact commands run in `gates_summary`.
"""


def default_gates_instructions():
    return "\n".join(f"   - `{cmd}`" for cmd in REPO_CONFIG["default_gates"])


def clamp_int(raw, default, lo, hi):
    if raw is None:
        return default
    return max(lo, min(int(raw), hi))


async def run_reviewer_isolated(
    angle,
    scope_text,
    focus,
    round_num,
    min_severity,
    prior_fixes,
    prior_rejected,
    timeout_secs,
    max_retries,
    model,
):
    prompt = build_reviewer_prompt(
        angle, scope_text, focus, round_num, min_severity, prior_fixes, prior_rejected
    )
    last_error = "unknown reviewer error"
    total_attempts = max_retries + 1
    for attempt in range(1, total_attempts + 1):
        role = (
            f"R{round_num}: {angle}"
            if attempt == 1
            else f"R{round_num}: {angle} (retry {attempt - 1})"
        )

        async def _invoke(r=role):
            return await agent(
                prompt=prompt,
                schema=FINDINGS_SCHEMA,
                type_name="research",
                role=r,
                model=model,
            )

        try:
            report = await asyncio.wait_for(_invoke(), timeout=timeout_secs)
            return {
                "angle": angle,
                "ok": True,
                "findings": report.get("findings", []),
                "error": None,
            }
        except asyncio.TimeoutError:
            last_error = f"timed out after {timeout_secs}s"
            log(
                f"Round {round_num} reviewer '{angle}' timed out after {timeout_secs}s "
                f"(attempt {attempt}/{total_attempts})."
            )
        except Exception as exc:
            last_error = str(exc)
            log(
                f"Round {round_num} reviewer '{angle}' failed: {last_error} "
                f"(attempt {attempt}/{total_attempts})."
            )
    return {"angle": angle, "ok": False, "findings": [], "error": last_error}


async def main():
    scope_text = normalize_scope(args.get("scope"))
    focus = str(args.get("focus") or "").strip()
    angles = args.get("angles") or DEFAULT_ANGLES
    if not isinstance(angles, list) or not angles:
        angles = DEFAULT_ANGLES
    angles = [str(a).strip() for a in angles if str(a).strip()]

    min_severity = str(args.get("min_severity") or "high").strip().lower()
    if min_severity not in ("critical", "high", "medium"):
        raise ValueError("args['min_severity'] must be one of: critical, high, medium")
    min_rank = SEVERITY_RANK[min_severity]

    max_rounds = clamp_int(args.get("max_rounds"), 4, 1, 8)
    dry_run = bool(args.get("dry_run", False))
    reviewer_timeout_secs = clamp_int(
        args.get("reviewer_timeout_secs"), DEFAULT_REVIEWER_TIMEOUT_SECS, 30, 1800
    )
    fixer_timeout_secs = clamp_int(
        args.get("fixer_timeout_secs"), DEFAULT_FIXER_TIMEOUT_SECS, 60, 3600
    )
    reviewer_retries = clamp_int(
        args.get("reviewer_retries"), DEFAULT_REVIEWER_RETRIES, 0, 2
    )
    reviewer_model = str(args.get("reviewer_model") or "inherit").strip()
    if reviewer_model not in VALID_MODELS:
        raise ValueError(f"args['reviewer_model'] must be one of: {', '.join(VALID_MODELS)}")

    custom_gates = args.get("gates")
    if isinstance(custom_gates, list) and custom_gates:
        gates_text = "\n".join(f"   - `{cmd}`" for cmd in custom_gates)
    else:
        gates_text = default_gates_instructions()

    prior_fixes = []
    prior_rejected = []
    round_summaries = []
    status = "MAX_ROUNDS_REACHED"

    log(
        f"Starting {REPO_CONFIG['project_name']} review loop (engine v{GOLDEN_ENGINE_VERSION}): "
        f"min_severity={min_severity}, max_rounds={max_rounds}, angles={len(angles)}, "
        f"dry_run={dry_run}, reviewer_timeout={reviewer_timeout_secs}s, "
        f"fixer_timeout={fixer_timeout_secs}s, reviewer_model={reviewer_model}"
    )

    for round_num in range(1, max_rounds + 1):
        phase(f"Round {round_num} — Parallel Review")
        reports = await parallel(
            angles,
            lambda angle, rn=round_num: run_reviewer_isolated(
                angle,
                scope_text,
                focus,
                rn,
                min_severity,
                prior_fixes,
                prior_rejected,
                reviewer_timeout_secs,
                reviewer_retries,
                reviewer_model,
            ),
        )

        failed_angles = [
            {"angle": r["angle"], "error": r["error"]} for r in reports if not r["ok"]
        ]
        if len(failed_angles) == len(angles):
            status = "STOPPED_REVIEWERS_FAILED"
            round_summaries.append(
                {
                    "round": round_num,
                    "significant_reported": 0,
                    "fixed": 0,
                    "rejected": 0,
                    "failed_angles": failed_angles,
                }
            )
            log(f"Stopping loop: all {len(angles)} reviewer(s) failed in Round {round_num}.")
            break

        all_findings = []
        for report in reports:
            angle = report["angle"]
            for finding in report.get("findings", []):
                enriched = dict(finding)
                enriched["angle"] = angle
                all_findings.append(enriched)

        significant = [
            f
            for f in all_findings
            if SEVERITY_RANK.get(f.get("severity", "low"), 0) >= min_rank
        ]
        significant.sort(key=lambda f: -SEVERITY_RANK.get(f.get("severity", "low"), 0))
        low_count = len(all_findings) - len(significant)

        log(
            f"Round {round_num}: {len(significant)} significant finding(s) (>= {min_severity}), "
            f"{low_count} lower-severity note(s), {len(failed_angles)} failed reviewer(s)."
        )

        if not significant:
            status = "CONVERGED_PARTIAL" if failed_angles else "CONVERGED"
            entry = {
                "round": round_num,
                "significant_reported": 0,
                "fixed": 0,
                "rejected": 0,
            }
            if failed_angles:
                entry["failed_angles"] = failed_angles
            round_summaries.append(entry)
            log(f"Round {round_num} ended with {status} (0 findings >= {min_severity}).")
            break

        if dry_run:
            status = "DRY_RUN_COMPLETE"
            entry = {
                "round": round_num,
                "significant_reported": len(significant),
                "findings": significant,
            }
            if failed_angles:
                entry["failed_angles"] = failed_angles
            round_summaries.append(entry)
            break

        phase(f"Round {round_num} — Triage, Fix & Verify")

        async def _invoke_fixer(rn=round_num, sig=significant):
            return await agent(
                prompt=build_fixer_prompt(
                    scope_text, focus, rn, min_severity, sig, gates_text
                ),
                schema=FIX_RESULT_SCHEMA,
                type_name="self",
                role=f"R{rn}: Fix & Verify",
            )

        try:
            fix_result = await asyncio.wait_for(_invoke_fixer(), timeout=fixer_timeout_secs)
        except asyncio.TimeoutError:
            status = "STOPPED_FIXER_TIMEOUT"
            entry = {
                "round": round_num,
                "significant_reported": len(significant),
                "fixed": 0,
                "rejected": 0,
                "gates_passed": False,
                "gates_summary": f"Fix & Verify timed out after {fixer_timeout_secs}s",
            }
            if failed_angles:
                entry["failed_angles"] = failed_angles
            round_summaries.append(entry)
            log(
                f"Stopping loop: Round {round_num} Fix & Verify timed out after {fixer_timeout_secs}s."
            )
            break

        fixed = fix_result.get("fixed", [])
        rejected = fix_result.get("rejected", [])
        gates_passed = bool(fix_result.get("gates_passed", False))

        prior_fixes.extend(fixed)
        prior_rejected.extend(rejected)
        entry = {
            "round": round_num,
            "significant_reported": len(significant),
            "fixed": len(fixed),
            "rejected": len(rejected),
            "gates_passed": gates_passed,
            "gates_summary": fix_result.get("gates_summary", ""),
        }
        if failed_angles:
            entry["failed_angles"] = failed_angles
        round_summaries.append(entry)
        log(
            f"Round {round_num} complete: fixed={len(fixed)}, rejected={len(rejected)}, "
            f"gates_passed={gates_passed}."
        )

        if not gates_passed:
            status = "STOPPED_GATES_FAILED"
            log("Stopping loop because verification gates failed.")
            break

        if not fixed:
            status = "CONVERGED_AFTER_TRIAGE" if not failed_angles else "CONVERGED_PARTIAL"
            log("All reported findings in this round were verified false positives — converged.")
            break

    summary = {
        "status": status,
        "engine_version": GOLDEN_ENGINE_VERSION,
        "rounds_executed": len(round_summaries),
        "total_fixed": len(prior_fixes),
        "total_rejected": len(prior_rejected),
        "rounds": round_summaries,
        "fixes": prior_fixes,
        "rejected": prior_rejected,
    }
    print(json.dumps(summary, indent=2))


await main()
