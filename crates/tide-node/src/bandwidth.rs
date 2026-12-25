//! Pace encrypted chunk payloads, not control messages. One FIFO per direction
//! per node. No future reservations: cancellation cannot strand a time slot.
use std::time::Duration;
use tide_core::config::NodeConfig;
use tokio::sync::Mutex;

#[derive(Default)]
pub(crate) struct Bandwidth {
    upload: Mutex<()>,
    download: Mutex<()>,
}

impl Bandwidth {
    pub async fn upload(&self, config: &NodeConfig, bytes: usize) {
        if config.upload_limit_bps != 0 || !config.bandwidth_schedule.is_empty() {
            let _turn = self.upload.lock().await;
            pace(config, bytes as u64, |(up, _)| up).await;
        }
    }

    pub async fn download(&self, config: &NodeConfig, bytes: u64) {
        if config.download_limit_bps != 0 || !config.bandwidth_schedule.is_empty() {
            let _turn = self.download.lock().await;
            pace(config, bytes, |(_, down)| down).await;
        }
    }
}

async fn pace(config: &NodeConfig, bytes: u64, direction: fn((u64, u64)) -> u64) {
    // Fixed-point byte-nanoseconds preserve fractional bytes at low rates.
    // Stop each wait at the UTC minute boundary to pick up schedule changes.
    let mut remaining = u128::from(bytes) * 1_000_000_000;
    while remaining != 0 {
        let now = tide_core::now_ms().rem_euclid(86_400_000) as u64;
        let rate = u128::from(direction(config.bandwidth_at((now / 60_000) as u16)));
        if rate == 0 {
            return;
        }
        let boundary = (60_000 - now % 60_000) * 1_000_000;
        let nanos = remaining.div_ceil(rate).min(u128::from(boundary));
        tokio::time::sleep(Duration::from_nanos(nanos as u64)).await;
        remaining = remaining.saturating_sub(nanos * rate);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_downloads_share_one_budget() {
        let limits = Bandwidth::default();
        let config = NodeConfig {
            download_limit_bps: 10_000,
            ..Default::default()
        };
        let start = tokio::time::Instant::now();
        tokio::join!(limits.download(&config, 200), limits.download(&config, 300));
        assert!(start.elapsed() >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn cancelled_upload_releases_turn_and_does_not_block_downloads() {
        let limits = Bandwidth::default();
        let config = NodeConfig {
            upload_limit_bps: 1,
            download_limit_bps: 1,
            ..Default::default()
        };
        {
            let upload = limits.upload(&config, 1024);
            tokio::pin!(upload);
            tokio::select! {
                biased;
                _ = &mut upload => panic!("upload escaped limit"),
                _ = limits.download(&config, 0) => {}
            }
            assert!(limits.upload.try_lock().is_err());
        }
        assert!(limits.upload.try_lock().is_ok());
    }
}
