use std::cell::Cell;

use tokio::time::sleep;

use super::*;

#[tokio::test(start_paused = true)]
async fn admitted_storage_retry_can_finish_after_retry_window() {
    let attempts = Cell::new(0);
    let result = retry_on_storage_outage(|| async {
        attempts.set(attempts.get() + 1);
        if attempts.get() == 1 {
            return Err(unavailable("initial archive read failed"));
        }
        slow_archive_scan().await;
        Ok(())
    })
    .await;

    result.unwrap();
    assert_eq!(attempts.get(), 2);
}

#[tokio::test(start_paused = true)]
async fn expired_retry_window_preserves_the_latest_storage_failure() {
    let attempts = Cell::new(0);
    let result = retry_on_storage_outage(|| async {
        attempts.set(attempts.get() + 1);
        if attempts.get() == 1 {
            return Err(unavailable("initial archive read failed"));
        }
        slow_archive_scan().await;
        Err::<(), _>(unavailable("replacement archive read failed"))
    })
    .await;

    let error = result.unwrap_err();
    assert_eq!(attempts.get(), 2);
    assert!(format!("{error:#}").contains("replacement archive read failed"));
}

async fn slow_archive_scan() {
    // Each simulated read completes inside its request timeout.
    for _ in 0..16 {
        sleep(Duration::from_secs(5)).await;
    }
}

fn unavailable(message: &str) -> anyhow::Error {
    DocError::from(ReplError::Store(StoreError::Unavailable(message.into()))).into()
}
