//! Conformance orchestrator executing YAML scenarios against a runner and optional
//! [`FaultController`] (`specs/conformance.md`).

use anyhow::{Context, Result, bail};
use serde_json::Value;

use crate::protocol::{RunnerResponse, StdioRunner};
use crate::proxy::{FaultController, ProxyFault};
use crate::scenario::{Scenario, ScenarioExpect, ScenarioStep};

/// Result of running one conformance scenario.
#[derive(Clone, Debug)]
pub struct ScenarioResult {
    pub id: String,
    pub area: String,
    pub passed: bool,
    pub failure_detail: Option<String>,
}

/// Summary report across a conformance suite run.
#[derive(Clone, Debug, Default)]
pub struct ConformanceReport {
    pub runner_name: String,
    pub results: Vec<ScenarioResult>,
}

impl ConformanceReport {
    /// Returns the count of passed scenarios.
    #[must_use]
    pub fn passed_count(&self) -> usize {
        self.results.iter().filter(|r| r.passed).count()
    }

    /// Returns `true` if every scenario passed.
    #[must_use]
    pub fn all_passed(&self) -> bool {
        self.results.iter().all(|r| r.passed)
    }
}

/// Orchestrates conformance scenarios against a runner and optional [`FaultController`].
pub struct ConformanceOrchestrator<'a> {
    proxy: Option<&'a dyn FaultController>,
}

impl<'a> ConformanceOrchestrator<'a> {
    /// Creates an orchestrator attached to an optional [`FaultController`].
    #[must_use]
    pub fn new<P: FaultController + 'a>(proxy: Option<&'a P>) -> Self {
        Self {
            proxy: proxy.map(|p| p as &'a dyn FaultController),
        }
    }

    /// Executes all `scenarios` sequentially against `runner`.
    pub async fn run_all(
        &self,
        runner: &mut StdioRunner,
        scenarios: &[Scenario],
    ) -> ConformanceReport {
        let mut report = ConformanceReport {
            runner_name: runner.name().to_owned(),
            results: Vec::with_capacity(scenarios.len()),
        };
        for scenario in scenarios {
            let outcome = self.run_scenario(runner, scenario).await;
            report.results.push(outcome);
        }
        report
    }

    /// Executes a single [`Scenario`] against `runner`.
    pub async fn run_scenario(
        &self,
        runner: &mut StdioRunner,
        scenario: &Scenario,
    ) -> ScenarioResult {
        if let Some(proxy) = self.proxy {
            proxy.clear_faults();
        }
        for (idx, step) in scenario.steps.iter().enumerate() {
            if let Err(err) = self.execute_step(runner, step).await {
                return ScenarioResult {
                    id: scenario.id.clone(),
                    area: scenario.area.clone(),
                    passed: false,
                    failure_detail: Some(format!("step #{idx} ({}): {err}", step.op)),
                };
            }
        }
        ScenarioResult {
            id: scenario.id.clone(),
            area: scenario.area.clone(),
            passed: true,
            failure_detail: None,
        }
    }

    async fn execute_step(&self, runner: &mut StdioRunner, step: &ScenarioStep) -> Result<()> {
        match step.op.as_str() {
            "proxy_fault" => self.apply_proxy_fault(&step.args),
            "proxy_clear" => {
                if let Some(proxy) = self.proxy {
                    proxy.clear_faults();
                }
                Ok(())
            }
            "proxy_assert_hits" => self.assert_proxy_hits(&step.args),
            _ => {
                let resp = runner.call(&step.op, step.args.clone()).await?;
                verify_expectation(&resp, &step.expect)
            }
        }
    }

    fn apply_proxy_fault(&self, args: &Value) -> Result<()> {
        let proxy = self
            .proxy
            .context("scenario uses proxy_fault but no FaultProxy is attached")?;
        let kind = args
            .get("kind")
            .and_then(Value::as_str)
            .context("proxy_fault missing 'kind'")?;
        let fault = match kind {
            "drop" => ProxyFault::DropConnection,
            "delay" => ProxyFault::DelayMs(args.get("ms").and_then(Value::as_u64).unwrap_or(50)),
            "status" => ProxyFault::InjectStatus {
                http_status: u16::try_from(
                    args.get("http_status")
                        .and_then(Value::as_u64)
                        .unwrap_or(503),
                )
                .unwrap_or(503),
                code: args
                    .get("code")
                    .and_then(Value::as_str)
                    .unwrap_or("Unavailable")
                    .to_owned(),
                reason: args
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("OVERLOADED")
                    .to_owned(),
                retry_after_ms: args.get("retry_after_ms").and_then(Value::as_u64),
            },
            "rewrite_unspecified" => ProxyFault::RewriteUnspecifiedEnum {
                field: args
                    .get("field")
                    .and_then(Value::as_str)
                    .unwrap_or("mode")
                    .to_owned(),
            },
            other => bail!("unknown proxy_fault kind '{other}'"),
        };
        proxy.push_fault(fault);
        Ok(())
    }

    fn assert_proxy_hits(&self, args: &Value) -> Result<()> {
        let proxy = self
            .proxy
            .context("scenario uses proxy_assert_hits without FaultProxy")?;
        let stats = proxy.stats();
        let min_req = args
            .get("min_requests")
            .and_then(Value::as_u64)
            .unwrap_or(1);
        if stats.total_requests < min_req {
            bail!(
                "expected at least {min_req} proxy requests, observed {}",
                stats.total_requests
            );
        }
        if let Some(min_rewrites) = args.get("min_routing_rewrites").and_then(Value::as_u64)
            && stats.routing_rewrites < min_rewrites
        {
            bail!(
                "expected at least {min_rewrites} routing rewrites, observed {}",
                stats.routing_rewrites
            );
        }
        Ok(())
    }
}

fn verify_expectation(resp: &RunnerResponse, expect: &ScenarioExpect) -> Result<()> {
    if let Some(want_ok) = expect.ok
        && resp.ok != want_ok
    {
        bail!(
            "expected ok={want_ok}, got ok={} (error={:?}, value={})",
            resp.ok,
            resp.error,
            resp.value
        );
    }
    if let Some(want_kind) = &expect.error_kind {
        let got = resp.error.as_ref().map_or("", |e| e.kind.as_str());
        if got != want_kind {
            bail!(
                "expected error_kind='{want_kind}', got '{got}' ({:?})",
                resp.error
            );
        }
    }
    if let Some(want_hex) = &expect.hex {
        let got = resp.value.get("hex").and_then(Value::as_str).unwrap_or("");
        if got != want_hex {
            bail!("expected hex='{want_hex}', got '{got}'");
        }
    }
    if let Some(want_tr) = &expect.translated {
        let got = resp
            .value
            .get("translated")
            .and_then(Value::as_str)
            .unwrap_or("");
        if got != want_tr {
            bail!("expected translated='{want_tr}', got '{got}'");
        }
    }
    verify_doc_and_count_expectations(resp, expect)
}

fn verify_doc_and_count_expectations(resp: &RunnerResponse, expect: &ScenarioExpect) -> Result<()> {
    if let Some(field) = &expect.doc_field {
        let doc_json = resp
            .value
            .get("document")
            .and_then(|d| d.get("json"))
            .unwrap_or(&Value::Null);
        let got = doc_json.get(field);
        if got != expect.doc_value.as_ref() {
            bail!(
                "expected document.json.{field}={:?}, got {got:?}",
                expect.doc_value
            );
        }
    }
    if expect.min_count.is_some() || expect.exact_count.is_some() {
        let arr_len = resp
            .value
            .get("documents")
            .or_else(|| resp.value.get("items"))
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        if let Some(min_c) = expect.min_count
            && arr_len < min_c
        {
            bail!("expected count >= {min_c}, got {arr_len}");
        }
        if let Some(exact_c) = expect.exact_count
            && arr_len != exact_c
        {
            bail!("expected count == {exact_c}, got {arr_len}");
        }
    }
    if let Some(min_att) = expect.min_attempts
        && resp.attempts < min_att
    {
        bail!("expected attempts >= {min_att}, got {}", resp.attempts);
    }
    Ok(())
}
