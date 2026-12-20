use super::*;

#[tokio::test]
async fn reclaimed_bootstrap_retries_an_unavailable_head_readback() {
    let mut startup = prepared(true).await;
    startup.record_barrier_commit();
    let mut record = startup.record();
    let readback = PausedReadbackStore::new(
        startup.ctx.env.shared_primary_store(),
        head_path(PARTITION).unwrap(),
        2,
    )
    .with_error(strata_substrate::StoreError::Unavailable(
        "bootstrap head busy".into(),
    ));

    let _worker = archive_runtime::prepare_bootstrap_with_readback(
        &mut startup.ctx,
        Some(&mut record),
        Some(&startup.anchor),
        &readback,
    )
    .await
    .unwrap()
    .unwrap();
    readback.captured.notified().await;
    assert_eq!(record, startup.record());
    assert_eq!(startup.queued().await, startup.barrier);
}
