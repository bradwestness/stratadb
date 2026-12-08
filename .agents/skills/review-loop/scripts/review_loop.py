"""Convergent multi-reviewer audit-and-fix workflow for `run_workflow` in StrataDB.

Iterates parallel fresh read-only reviewers -> structured severity filter ->
single verifying fixer until no significant findings remain (or `max_rounds`).
"""

import json

DEFAULT_ANGLES = [
    "Durability, Crash Safety & Storage Corruption",
    "Concurrency, Lifecycle & State Races",
    "Determinism, Substrate Isolation & Protocol Invariants",
    "Security, Resource Bounds & Error Handling",
]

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


def build_reviewer_prompt(angle, scope_text, focus, round_num, min_severity, prior_fixes, prior_rejected):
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

    return f"""You are an adversarial code reviewer for StrataDB conducting Round {round_num} from the angle: **{angle}**.

## Target Scope
{scope_text}
{focus_block}{prior_fix_block}{rejected_block}
## Rules
1. Read the actual source files (and any directly relevant callers/tests and `AGENTS.md`) before reporting anything.
2. Only report **real, concrete bugs, durability/crash-safety hazards, corruption risks, races, determinism/substrate-isolation violations, crashes/panics, or broken invariants** — never style nits, theoretical refactors, or speculative issues without a clear failure path.
3. Severity calibration:
   - `critical`: silent data loss/corruption, broken crash recovery or fencing (`I1`–`I9` / `OS1`–`OS12` / `LD1`–`LD5`), security bypass, panic in production path, or deterministic deadlock/hang.
   - `high`: realistic race condition, wrong error classification, resource/FD/disk leak, non-determinism in engine/sim crates, substrate boundary violation, or broken recovery/failover edge case.
   - `medium`: real edge-case bug with narrower blast radius.
   - `low`: minor polish or defensive hardening (will NOT trigger another loop round when min_severity is `{min_severity}`).
4. Every finding MUST cite exact file path, line range, concrete code evidence, a step-by-step failure scenario, and a minimal suggested fix.
5. If no real issues remain from your angle, return `{{"findings": []}}` — do NOT invent findings to fill the list.
"""


def build_fixer_prompt(scope_text, focus, round_num, min_severity, significant_findings, gates_text):
    findings_json = json.dumps(significant_findings, indent=2)
    focus_block = f"\n## Specific Focus\n{focus}\n" if focus else ""
    return f"""You are the Fix & Verify engineer for Round {round_num} of a StrataDB convergent review loop.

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
   - Follow `AGENTS.md` strictly (workspace-wide `unsafe_code = "forbid"`, strict substrate crate isolation, deterministic engine/sim code with `BTreeMap` and `biased;` `tokio::select!`, typed `thiserror` errors in library crates, clean modular decomposition with `./scripts/check-file-sizes.sh` <= 500 lines/file, deterministic flake-free tests).
   - Add or extend targeted unit/integration regression tests for each meaningful fix.
   - Do NOT commit or push — leave verified edits in the working tree.
4. **Run verification gates before finishing:**
{gates_text}
5. Set `gates_passed: true` ONLY if every relevant gate exited with status 0. Summarize exact commands run in `gates_summary`.
"""


def default_gates_instructions():
    return """   - `./scripts/check-file-sizes.sh`
   - `cargo fmt && cargo fmt --check`
   - `cargo clippy --workspace --all-targets -- -D warnings`
   - `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace --lib`
   - `cargo test --workspace`"""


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

    max_rounds = int(args.get("max_rounds") or 4)
    max_rounds = max(1, min(max_rounds, 8))
    dry_run = bool(args.get("dry_run", False))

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
        f"Starting StrataDB review loop: min_severity={min_severity}, max_rounds={max_rounds}, "
        f"angles={len(angles)}, dry_run={dry_run}"
    )

    for round_num in range(1, max_rounds + 1):
        phase(f"Round {round_num} — Parallel Review")
        reports = await parallel(
            angles,
            lambda angle, rn=round_num: agent(
                prompt=build_reviewer_prompt(
                    angle, scope_text, focus, rn, min_severity, prior_fixes, prior_rejected
                ),
                schema=FINDINGS_SCHEMA,
                type_name="research",
                role=f"R{rn}: {angle}",
            ),
        )

        all_findings = []
        for angle, report in zip(angles, reports):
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
            f"{low_count} lower-severity note(s)."
        )

        if not significant:
            status = "CONVERGED"
            round_summaries.append(
                {"round": round_num, "significant_reported": 0, "fixed": 0, "rejected": 0}
            )
            log(f"Converged cleanly in Round {round_num} with 0 findings >= {min_severity}.")
            break

        if dry_run:
            status = "DRY_RUN_COMPLETE"
            round_summaries.append(
                {
                    "round": round_num,
                    "significant_reported": len(significant),
                    "findings": significant,
                }
            )
            break

        phase(f"Round {round_num} — Triage, Fix & Verify")
        fix_result = await agent(
            prompt=build_fixer_prompt(
                scope_text, focus, round_num, min_severity, significant, gates_text
            ),
            schema=FIX_RESULT_SCHEMA,
            type_name="self",
            role=f"R{round_num}: Fix & Verify",
        )

        fixed = fix_result.get("fixed", [])
        rejected = fix_result.get("rejected", [])
        gates_passed = bool(fix_result.get("gates_passed", False))

        prior_fixes.extend(fixed)
        prior_rejected.extend(rejected)
        round_summaries.append(
            {
                "round": round_num,
                "significant_reported": len(significant),
                "fixed": len(fixed),
                "rejected": len(rejected),
                "gates_passed": gates_passed,
                "gates_summary": fix_result.get("gates_summary", ""),
            }
        )
        log(
            f"Round {round_num} complete: fixed={len(fixed)}, rejected={len(rejected)}, "
            f"gates_passed={gates_passed}."
        )

        if not gates_passed:
            status = "STOPPED_GATES_FAILED"
            log("Stopping loop because verification gates failed.")
            break

        if not fixed:
            status = "CONVERGED_AFTER_TRIAGE"
            log("All reported findings in this round were verified false positives — converged.")
            break

    summary = {
        "status": status,
        "rounds_executed": len(round_summaries),
        "total_fixed": len(prior_fixes),
        "total_rejected": len(prior_rejected),
        "rounds": round_summaries,
        "fixes": prior_fixes,
        "rejected": prior_rejected,
    }
    print(json.dumps(summary, indent=2))


await main()
