//! Deterministic key distributions (uniform and Zipfian) and synthetic document builders.

use bytes::Bytes;
use rand::Rng;
use stratadb_client::KeyElement;

const DEPARTMENTS: &[&str] = &["electronics", "home", "outdoors", "studio"];
const CATEGORIES: &[&str] = &["audio", "compute", "lighting", "tools", "wearables"];
const BRANDS: &[&str] = &["acoustix", "brewco", "lumina", "nordic", "sonora", "velox"];

/// Key access pattern distribution for benchmark workers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum KeyDistribution {
    Uniform,
    Zipf,
}

/// Fast Zipfian key index sampler (`0..n`, skew parameter `theta = 0.99`, Gray et al.).
#[derive(Clone, Debug)]
pub struct ZipfSampler {
    n: u64,
    alpha: f64,
    zetan: f64,
    eta: f64,
    theta: f64,
}

impl ZipfSampler {
    /// Builds a Zipfian sampler over `0..n` with classic YCSB skew `theta = 0.99`.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn new(n: u64, theta: f64) -> Self {
        let items = n.max(1);
        let zeta_n = zeta(items, theta);
        let zeta_two = zeta(2, theta);
        let alpha = 1.0 / (1.0 - theta);
        let eta = (1.0 - (2.0 / (items as f64)).powf(1.0 - theta)) / (1.0 - zeta_two / zeta_n);
        Self {
            n: items,
            alpha,
            zetan: zeta_n,
            eta,
            theta,
        }
    }

    /// Samples one key index in `0..n`.
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss
    )]
    pub fn sample<R: Rng>(&self, rng: &mut R) -> u64 {
        if self.n <= 1 {
            return 0;
        }
        let u: f64 = rng.random();
        let uz = u * self.zetan;
        if uz < 1.0 {
            return 0;
        }
        if uz < 1.0 + 0.5_f64.powf(self.theta) {
            return 1;
        }
        let idx = ((self.n as f64) * (self.eta * u - self.eta + 1.0).powf(self.alpha)) as u64;
        idx.min(self.n - 1)
    }
}

#[allow(clippy::cast_precision_loss)]
fn zeta(n: u64, theta: f64) -> f64 {
    // Exact sum for small/medium keyspaces; Euler-Maclaurin approximation above 100k keys.
    let direct_limit = n.min(100_000);
    let mut sum = 0.0_f64;
    for i in 1..=direct_limit {
        sum += 1.0 / (i as f64).powf(theta);
    }
    if n > direct_limit {
        let a = direct_limit as f64;
        let b = n as f64;
        let one_minus = 1.0 - theta;
        sum += (b.powf(one_minus) - a.powf(one_minus)) / one_minus;
    }
    sum
}

/// Maps a numeric key ID into a deterministic 4-level hierarchical catalog tuple:
/// `(department, category, brand, sku)`.
#[must_use]
pub fn catalog_key(id: u64) -> Vec<KeyElement> {
    let dept = DEPARTMENTS[usize::try_from(id % (DEPARTMENTS.len() as u64)).unwrap_or(0)];
    let cat = CATEGORIES[usize::try_from((id / 4) % (CATEGORIES.len() as u64)).unwrap_or(0)];
    let brand = BRANDS[usize::try_from((id / 20) % (BRANDS.len() as u64)).unwrap_or(0)];
    let sku = format!("sku-{id:08}");
    vec![
        KeyElement::str(dept),
        KeyElement::str(cat),
        KeyElement::str(brand),
        KeyElement::str(sku),
    ]
}

/// Builds a synthetic UTF-8 JSON document padded to approximately `payload_bytes`.
#[must_use]
pub fn build_catalog_doc(id: u64, seq: u64, payload_bytes: usize) -> Bytes {
    let brand = BRANDS[usize::try_from((id / 20) % (BRANDS.len() as u64)).unwrap_or(0)];
    let price = 10 + (id % 500);
    let stock = 1 + ((id + seq) % 50);
    let base = format!(
        r#"{{"id":{id},"seq":{seq},"brand":"{brand}","price":{price},"stock":{stock},"status":"active","pad":""}}"#
    );
    if payload_bytes <= base.len() {
        return Bytes::from(base.into_bytes());
    }
    let pad_len = payload_bytes - base.len();
    let pad = "x".repeat(pad_len);
    let full = format!(
        r#"{{"id":{id},"seq":{seq},"brand":"{brand}","price":{price},"stock":{stock},"status":"active","pad":"{pad}"}}"#
    );
    Bytes::from(full.into_bytes())
}

#[cfg(test)]
mod tests {
    use rand::SeedableRng;
    use rand::rngs::SmallRng;

    use super::*;

    #[test]
    fn zipf_sampler_concentrates_hits_on_hot_keys() {
        let zipf = ZipfSampler::new(1_000, 0.99);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut hot = 0_u64;
        for _ in 0..5_000 {
            if zipf.sample(&mut rng) < 50 {
                hot += 1;
            }
        }
        assert!(
            hot > 2_000,
            "expected Zipf hot concentration, got {hot}/5000"
        );
    }

    #[test]
    fn catalog_doc_hits_target_payload_size() {
        let doc = build_catalog_doc(7, 1, 1024);
        assert_eq!(doc.len(), 1024);
        let v: serde_json::Value = serde_json::from_slice(&doc).expect("valid json");
        assert_eq!(v["id"], 7);
    }
}
