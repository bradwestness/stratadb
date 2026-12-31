//! Shared multi-language SDK conformance runner discovery & compilation helpers.

use std::path::{Path, PathBuf};
use std::process::Command;

pub struct PreparedRunner {
    pub name: String,
    pub program: PathBuf,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
}

pub fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("canonical repo root")
}

fn command_available(cmd: &str, check_arg: &str) -> bool {
    Command::new(cmd)
        .arg(check_arg)
        .output()
        .is_ok_and(|o| o.status.success())
}

fn find_dotnet() -> Option<PathBuf> {
    if command_available("dotnet", "--version") {
        return Some(PathBuf::from("dotnet"));
    }
    let home = std::env::var("HOME").ok()?;
    let candidate = PathBuf::from(home).join(".dotnet/dotnet");
    candidate.exists().then_some(candidate).filter(|p| {
        Command::new(p)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    })
}

fn find_terrane() -> Option<PathBuf> {
    if command_available("terrane", "--version") {
        return Some(PathBuf::from("terrane"));
    }
    let mut candidates = Vec::new();
    if let Ok(home) = std::env::var("HOME") {
        candidates.push(PathBuf::from(home).join(".terrane/bin/terrane"));
    }
    candidates.push(PathBuf::from("/home/linuxbrew/.linuxbrew/bin/terrane"));
    candidates.into_iter().find(|p| {
        p.exists()
            && Command::new(p)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
    })
}

pub fn prepare_runners(root: &Path, scratch: &Path, rust_bin: &str) -> Vec<PreparedRunner> {
    let mut list = vec![PreparedRunner {
        name: "rust".to_owned(),
        program: PathBuf::from(rust_bin),
        args: vec![],
        cwd: None,
    }];
    if command_available("deno", "--version") {
        list.push(PreparedRunner {
            name: "typescript".to_owned(),
            program: PathBuf::from("deno"),
            args: vec![
                "run".to_owned(),
                "--allow-net".to_owned(),
                "--allow-env".to_owned(),
                "runner.ts".to_owned(),
            ],
            cwd: Some(root.join("sdks/typescript")),
        });
    }
    if command_available("python3", "--version") {
        list.push(PreparedRunner {
            name: "python".to_owned(),
            program: PathBuf::from("python3"),
            args: vec!["-u".to_owned(), "runner.py".to_owned()],
            cwd: Some(root.join("sdks/python")),
        });
    }
    if let Some(r) = prepare_go_runner(root, scratch) {
        list.push(r);
    }
    if let Some(r) = prepare_dotnet_runner(root) {
        list.push(r);
    }
    if let Some(r) = prepare_jvm_runner(root, scratch) {
        list.push(r);
    }
    if let Some(r) = prepare_terrane_runner(root, scratch) {
        list.push(r);
    }
    list
}

fn prepare_go_runner(root: &Path, scratch: &Path) -> Option<PreparedRunner> {
    if !command_available("go", "version") {
        return None;
    }
    let out_bin = scratch.join("go-conformance-runner");
    let status = Command::new("go")
        .args(["build", "-o"])
        .arg(&out_bin)
        .arg("./cmd/conformance-runner")
        .current_dir(root.join("sdks/go"))
        .status()
        .ok()?;
    assert!(status.success(), "go build conformance-runner failed");
    Some(PreparedRunner {
        name: "go".to_owned(),
        program: out_bin,
        args: vec![],
        cwd: None,
    })
}

fn prepare_dotnet_runner(root: &Path) -> Option<PreparedRunner> {
    let dotnet = find_dotnet()?;
    let proj =
        root.join("sdks/dotnet/src/StrataDb.ConformanceRunner/StrataDb.ConformanceRunner.csproj");
    let status = Command::new(&dotnet)
        .args(["build", "-v", "q"])
        .arg(&proj)
        .status()
        .ok()?;
    assert!(
        status.success(),
        "dotnet build StrataDb.ConformanceRunner failed"
    );
    let dll = root.join(
        "sdks/dotnet/src/StrataDb.ConformanceRunner/bin/Debug/net10.0/StrataDb.ConformanceRunner.dll",
    );
    Some(PreparedRunner {
        name: "dotnet".to_owned(),
        program: dotnet,
        args: vec![dll.to_string_lossy().into_owned()],
        cwd: None,
    })
}

fn prepare_jvm_runner(root: &Path, scratch: &Path) -> Option<PreparedRunner> {
    if !command_available("javac", "-version") || !command_available("java", "-version") {
        return None;
    }
    let classes_dir = scratch.join("jvm-conformance-classes");
    std::fs::create_dir_all(&classes_dir).ok()?;
    let src_dir = root.join("sdks/jvm/src/main/java/io/stratadb/client");
    let sources: Vec<PathBuf> = std::fs::read_dir(&src_dir)
        .ok()?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "java"))
        .collect();
    let status = Command::new("javac")
        .arg("-d")
        .arg(&classes_dir)
        .args(&sources)
        .status()
        .ok()?;
    assert!(status.success(), "javac JVM runner failed");
    Some(PreparedRunner {
        name: "jvm".to_owned(),
        program: PathBuf::from("java"),
        args: vec![
            "-cp".to_owned(),
            classes_dir.to_string_lossy().into_owned(),
            "io.stratadb.client.ConformanceRunner".to_owned(),
        ],
        cwd: None,
    })
}

fn prepare_terrane_runner(root: &Path, scratch: &Path) -> Option<PreparedRunner> {
    let terrane = find_terrane()?;
    let out_bin = scratch.join("terrane-conformance-runner");
    let status = Command::new(&terrane)
        .args([
            "build",
            "plates/conformance_runner",
            "--native",
            "--no-verify",
            "-o",
        ])
        .arg(&out_bin)
        .current_dir(root.join("sdks/terrane"))
        .status()
        .ok()?;
    assert!(status.success(), "terrane build conformance_runner failed");
    Some(PreparedRunner {
        name: "terrane".to_owned(),
        program: out_bin,
        args: vec![],
        cwd: None,
    })
}
