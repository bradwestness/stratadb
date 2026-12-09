use super::*;

#[test]
fn parses_aws_s3_url() {
    let cfg = CloudStoreConfig::from_url("s3://strata-prod?region=us-west-2").expect("s3");
    assert_eq!(
        cfg,
        CloudStoreConfig::S3 {
            bucket: "strata-prod".to_owned(),
            region: "us-west-2".to_owned(),
            redundancy: Redundancy::MultiZone,
        }
    );
}

#[test]
fn parses_r2_and_minio_s3_compatible_urls() {
    let r2 = CloudStoreConfig::from_url(
        "s3://strata-r2?endpoint=https://acct.r2.cloudflarestorage.com&region=auto",
    )
    .expect("r2");
    assert_eq!(
        r2,
        CloudStoreConfig::S3Compatible {
            bucket: "strata-r2".to_owned(),
            endpoint: "https://acct.r2.cloudflarestorage.com".to_owned(),
            region: "auto".to_owned(),
            allow_http: false,
            redundancy: Redundancy::MultiZone,
        }
    );

    let minio = CloudStoreConfig::from_url(
        "s3://dev?endpoint=http://127.0.0.1:9000&allow_http=true&redundancy=single-zone",
    )
    .expect("minio");
    assert_eq!(
        minio,
        CloudStoreConfig::S3Compatible {
            bucket: "dev".to_owned(),
            endpoint: "http://127.0.0.1:9000".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
            redundancy: Redundancy::SingleZone,
        }
    );
}

#[test]
fn parses_gcs_and_azure_urls() {
    let gcs = CloudStoreConfig::from_url("gs://my-gcs-bucket").expect("gcs");
    assert_eq!(
        gcs,
        CloudStoreConfig::Gcs {
            bucket: "my-gcs-bucket".to_owned(),
            endpoint: None,
            allow_http: false,
            redundancy: Redundancy::MultiZone,
        }
    );

    let gcs_emu = CloudStoreConfig::from_url(
        "gs://strata-test?endpoint=http://127.0.0.1:4443&allow_http=true&redundancy=single-zone",
    )
    .expect("gcs emulator");
    assert_eq!(
        gcs_emu,
        CloudStoreConfig::Gcs {
            bucket: "strata-test".to_owned(),
            endpoint: Some("http://127.0.0.1:4443".to_owned()),
            allow_http: true,
            redundancy: Redundancy::SingleZone,
        }
    );

    let az = CloudStoreConfig::from_url(
        "az://devstoreaccount1/strata?endpoint=http://127.0.0.1:10000/devstoreaccount1&allow_http=true&redundancy=single-zone",
    )
    .expect("az");
    assert_eq!(
        az,
        CloudStoreConfig::AzureBlob {
            account: "devstoreaccount1".to_owned(),
            container: "strata".to_owned(),
            endpoint: Some("http://127.0.0.1:10000/devstoreaccount1".to_owned()),
            allow_http: true,
            redundancy: Redundancy::SingleZone,
        }
    );
}

#[test]
fn rejects_invalid_urls_prefixes_and_unknown_or_empty_params() {
    let cases = [
        "s3://missing-region",
        "az://missing-container",
        "ftp://unsupported/bucket",
        // Path prefixes must not be silently dropped.
        "s3://shared-bucket/cluster-a?region=us-west-2",
        "gs://shared-bucket/cluster-a",
        "az://acct/container/cluster-a",
        "az://acct//container",
        // Unknown or misspelled query keys (OS12 bypass guard).
        "s3://onezone?region=us-east-1&redudancy=single-zone",
        "gs://my-bucket?region=us-central1",
        "az://acct/container?bogus=1",
        // Duplicate query keys.
        "s3://bucket?region=us-east-1&region=us-west-2",
        // Empty values.
        "s3://bucket?region=",
        "s3://bucket?endpoint=&region=us-east-1",
        "s3://bucket?endpoint=https://example.com&region=",
        "gs://bucket?endpoint=",
        // allow_http without endpoint, or http:// endpoint without allow_http=true.
        "s3://bucket?region=us-east-1&allow_http=true",
        "az://acct/container?allow_http=true",
        "gs://bucket?allow_http=true",
        "s3://bucket?endpoint=http://127.0.0.1:9000",
        "az://acct/container?endpoint=http://127.0.0.1:10000/acct",
        "gs://bucket?endpoint=http://127.0.0.1:4443",
        "s3://bucket?endpoint=ftp://127.0.0.1:9000",
        "gs://bucket?endpoint=ftp://127.0.0.1:4443",
        // Unexpected URL envelope parts, control chars, whitespace, and endpoint query/fragment.
        "s3://user:secret@bucket?region=us-east-1",
        "s3://bucket:9000?region=us-east-1",
        "s3://bucket?region=us-east-1#frag",
        "s3://bucket?region=us-east-1%0d%0a",
        "s3://bucket?region=%20us-east-1",
        "s3://bucket?endpoint=https://minio.local?foo=bar",
        "s3://bucket?endpoint=https://minio.local%23frag",
        "s3://bucket?endpoint=https://user:pass@minio.local",
        " s3://bucket?region=us-east-1",
        "s3://bucket?region=us-east-1\n",
    ];
    for raw in cases {
        assert!(
            CloudStoreConfig::from_url(raw).is_err(),
            "expected invalid URL to be rejected: {raw}"
        );
    }
}

#[test]
fn malformed_url_error_does_not_echo_raw_credentials() {
    let err = CloudStoreConfig::from_url("s3://user:super-secret-token@bad host")
        .expect_err("malformed URL must fail");
    let msg = err.to_string();
    assert!(
        !msg.contains("super-secret-token"),
        "error message must not leak raw URL credentials: {msg}"
    );
}
