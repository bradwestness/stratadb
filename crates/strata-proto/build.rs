//! Pure-Rust protobuf and Tonic gRPC codegen using `protox` (no system `protoc` required).

use std::env;
use std::fs;
use std::path::PathBuf;

use prost::Message;

const PROTO_FILES: &[&str] = &[
    "strata/peer/v1/peer.proto",
    "strata/v1/types.proto",
    "strata/v1/errors.proto",
    "strata/v1/document.proto",
    "strata/v1/feed.proto",
    "strata/v1/admin.proto",
    "strata/testing/v1/test_control.proto",
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let local_proto = manifest_dir.join("proto");
    let proto_root = if local_proto.join("strata/v1/types.proto").exists() {
        local_proto
    } else {
        manifest_dir.join("../../proto")
    };
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);

    println!("cargo:rerun-if-changed={}", proto_root.display());
    for rel in PROTO_FILES {
        println!("cargo:rerun-if-changed={}", proto_root.join(rel).display());
    }

    let fds = protox::compile(PROTO_FILES, [&proto_root])?;
    let descriptor_bytes = fds.encode_to_vec();
    fs::write(out_dir.join("strata_descriptor.bin"), descriptor_bytes)?;

    let mut prost_cfg = prost_build::Config::new();
    prost_cfg.bytes(["."]);

    if env::var_os("CARGO_FEATURE_GRPC").is_some() {
        tonic_prost_build::configure()
            .build_client(true)
            .build_server(true)
            .out_dir(&out_dir)
            .compile_fds_with_config(fds, prost_cfg)?;
    } else {
        prost_cfg.out_dir(&out_dir).compile_fds(fds)?;
    }

    Ok(())
}
