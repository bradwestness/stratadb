use strata_substrate::{Epoch, ObjectPath};

use super::{tests::assert_status, *};

#[test]
fn sst_read_failures_carry_structured_retry_details() {
    let cases = [
        (
            DocError::BaseStore(SstStoreError::ReaderFillBusy),
            "OVERLOADED",
            v1::UnavailableReason::Overloaded,
            100,
        ),
        (
            DocError::BaseStore(SstStoreError::Store(StoreError::Unavailable(
                "sst read timed out".into(),
            ))),
            "NO_QUORUM",
            v1::UnavailableReason::NoQuorum,
            0,
        ),
        (
            DocError::MutationStagingTimeout,
            "OVERLOADED",
            v1::UnavailableReason::Overloaded,
            100,
        ),
    ];
    for (error, reason, unavailable_reason, retry_after_ms) in cases {
        let status = map_doc_error(&error);
        let detail = assert_status(&status, Code::Unavailable, reason);
        assert_eq!(
            detail.detail,
            Some(v1::error_detail::Detail::Unavailable(v1::Unavailable {
                reason: unavailable_reason as i32,
                retry_after_ms,
            }))
        );
    }
}

#[test]
fn maps_transient_repl_and_store_errors_to_unavailable_with_detail() {
    let fenced = map_repl_error(&ReplError::Fenced {
        promised_epoch: Epoch(3),
    });
    let detail = assert_status(&fenced, Code::Unavailable, "FENCED");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::Unavailable(u))
            if u.reason == v1::UnavailableReason::Fenced as i32
    ));

    let stepped = map_repl_error(&ReplError::SteppedDown);
    let detail = assert_status(&stepped, Code::Unavailable, "FENCED");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::Unavailable(u))
            if u.reason == v1::UnavailableReason::Fenced as i32
    ));

    let activating = map_repl_error(&ReplError::EpochNotActivated { epoch: Epoch(2) });
    let detail = assert_status(&activating, Code::Unavailable, "ACTIVATING");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::Unavailable(u))
            if u.reason == v1::UnavailableReason::Activating as i32
    ));

    let store_unavail = map_coord_error(&CoordError::Store(StoreError::Unavailable(
        "s3 503".to_owned(),
    )));
    let detail = assert_status(&store_unavail, Code::Unavailable, "NO_QUORUM");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::Unavailable(u))
            if u.reason == v1::UnavailableReason::NoQuorum as i32
    ));

    let store_precond = map_coord_error(&CoordError::Store(StoreError::Precondition(
        ObjectPath::parse("partitions/p0/head").expect("path"),
    )));
    let detail = assert_status(&store_precond, Code::Unavailable, "FENCED");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::Unavailable(u))
            if u.reason == v1::UnavailableReason::Fenced as i32
    ));
}
