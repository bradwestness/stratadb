//! Pure-Rust, zero-`unsafe` CRC32C (Castagnoli / RFC 3720) implementation using
//! slicing-by-4 lookup tables.

const POLY: u32 = 0x82F6_3B78;

const TABLES: [[u32; 256]; 4] = build_tables();

const fn build_tables() -> [[u32; 256]; 4] {
    let mut tables = [[0_u32; 256]; 4];
    let mut i = 0_u32;
    while i < 256 {
        let mut crc = i;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ POLY;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        tables[0][i as usize] = crc;
        i += 1;
    }

    let mut t = 1;
    while t < 4 {
        let mut j = 0;
        while j < 256 {
            let prev = tables[t - 1][j];
            tables[t][j] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            j += 1;
        }
        t += 1;
    }
    tables
}

/// Computes the RFC 3720 CRC32C checksum of `data`.
#[must_use]
pub(crate) fn crc32c(data: &[u8]) -> u32 {
    crc32c_append(0, data)
}

/// Extends an existing CRC32C checksum with `data`.
#[must_use]
pub(crate) fn crc32c_append(initial: u32, data: &[u8]) -> u32 {
    let mut crc = !initial;
    let (chunks, remainder) = data.as_chunks::<4>();
    for chunk in chunks {
        let word = u32::from_le_bytes(*chunk) ^ crc;
        crc = TABLES[3][(word & 0xFF) as usize]
            ^ TABLES[2][((word >> 8) & 0xFF) as usize]
            ^ TABLES[1][((word >> 16) & 0xFF) as usize]
            ^ TABLES[0][((word >> 24) & 0xFF) as usize];
    }
    for &byte in remainder {
        let idx = ((crc ^ u32::from(byte)) & 0xFF) as usize;
        crc = (crc >> 8) ^ TABLES[0][idx];
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_rfc3720_castagnoli_test_vectors() {
        assert_eq!(crc32c(b""), 0x0000_0000);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);

        let zeros = [0_u8; 32];
        assert_eq!(crc32c(&zeros), 0x8A91_36AA);

        let ones = [0xFF_u8; 32];
        assert_eq!(crc32c(&ones), 0x62A8_AB43);

        let ascending: Vec<u8> = (0_u8..32).collect();
        assert_eq!(crc32c(&ascending), 0x46DD_794E);

        let descending: Vec<u8> = (0_u8..32).rev().collect();
        assert_eq!(crc32c(&descending), 0x113F_DB5C);
    }

    #[test]
    fn incremental_append_matches_single_pass() {
        let payload = b"stratadb-formatted-journal-crc32c-test-payload";
        let whole = crc32c(payload);
        for split in 0..=payload.len() {
            let part1 = crc32c(&payload[..split]);
            let combined = crc32c_append(part1, &payload[split..]);
            assert_eq!(combined, whole, "mismatch at split={split}");
        }
    }
}
