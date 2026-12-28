//! Stdio JSON-lines protocol for driving language SDK conformance runners (`specs/conformance.md` §1.3).

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(15);

/// Single JSON-line command sent to a language runner's `stdin`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunnerRequest {
    pub op: String,
    #[serde(default)]
    pub args: Value,
}

/// Structured error returned by a language runner (never leaking transport types).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerError {
    pub kind: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub outcome_unknown: bool,
}

/// Single JSON-line response emitted on a language runner's `stdout`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunnerResponse {
    pub ok: bool,
    #[serde(default)]
    pub value: Value,
    #[serde(default)]
    pub error: Option<RunnerError>,
    #[serde(default = "default_attempts")]
    pub attempts: u32,
}

const fn default_attempts() -> u32 {
    1
}

impl RunnerResponse {
    /// Constructs a successful response with `attempts = 1`.
    #[must_use]
    pub const fn success(value: Value, attempts: u32) -> Self {
        Self {
            ok: true,
            value,
            error: None,
            attempts,
        }
    }

    /// Constructs a failed response with structured [`RunnerError`].
    #[must_use]
    pub fn failure(
        kind: impl Into<String>,
        reason: impl Into<String>,
        message: impl Into<String>,
        outcome_unknown: bool,
        attempts: u32,
    ) -> Self {
        Self {
            ok: false,
            value: Value::Null,
            error: Some(RunnerError {
                kind: kind.into(),
                reason: reason.into(),
                message: message.into(),
                outcome_unknown,
            }),
            attempts,
        }
    }
}

/// Handle to a spawned external SDK conformance runner communicating over stdio JSON-lines.
pub struct StdioRunner {
    name: String,
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl StdioRunner {
    /// Spawns a language runner process with piped `stdin` and `stdout`.
    pub fn spawn(
        name: impl Into<String>,
        program: impl AsRef<Path>,
        args: &[&str],
        cwd: Option<&Path>,
    ) -> Result<Self> {
        let name = name.into();
        let mut cmd = Command::new(program.as_ref());
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawn conformance runner '{name}'"))?;
        let stdin = child.stdin.take().context("runner missing stdin pipe")?;
        let stdout = child.stdout.take().context("runner missing stdout pipe")?;
        Ok(Self {
            name,
            child,
            stdin,
            stdout: BufReader::new(stdout),
        })
    }

    /// Returns the human-readable SDK runner name (e.g. `"rust"`, `"typescript"`, `"go"`).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Sends one command and waits up to 15 seconds for the JSON-line response.
    pub async fn call(&mut self, op: &str, args: Value) -> Result<RunnerResponse> {
        let req = RunnerRequest {
            op: op.to_owned(),
            args,
        };
        let mut line = serde_json::to_string(&req)?;
        line.push('\n');
        self.stdin
            .write_all(line.as_bytes())
            .await
            .with_context(|| format!("write '{op}' to runner '{}'", self.name))?;
        self.stdin.flush().await?;

        let mut resp_line = String::new();
        let read_res = tokio::time::timeout(
            DEFAULT_COMMAND_TIMEOUT,
            self.stdout.read_line(&mut resp_line),
        )
        .await
        .with_context(|| format!("timed out waiting for '{}' on '{op}'", self.name))?
        .with_context(|| format!("read response from '{}' on '{op}'", self.name))?;
        if read_res == 0 {
            bail!(
                "runner '{}' closed stdout unexpectedly on '{op}'",
                self.name
            );
        }
        serde_json::from_str::<RunnerResponse>(resp_line.trim()).with_context(|| {
            format!(
                "decode JSON response from '{}' on '{op}': {}",
                self.name,
                resp_line.trim()
            )
        })
    }

    /// Requests clean shutdown of the runner process and reaps it.
    pub async fn close(mut self) -> Result<()> {
        let _ = self
            .call("close", Value::Object(serde_json::Map::new()))
            .await;
        drop(self.stdin);
        let _ = tokio::time::timeout(Duration::from_secs(3), self.child.wait()).await;
        let _ = self.child.kill().await;
        Ok(())
    }
}
