//! Fixed 48-byte locator for the two checksummed table metadata sections.

use std::ops::Range;

use bytes::{Buf, BufMut, Bytes};

use super::{MAX_SST_BYTES, SstError, wire};

const MAGIC: &[u8] = b"STST";
pub(super) const VERSION_V1: u16 = 1;
pub(super) const VERSION_V2: u16 = 2;
pub(super) const FOOTER_BYTES: usize = 48;

pub(super) struct Footer {
    pub(super) version: u16,
    pub(super) index: MetadataHandle,
    pub(super) filter: MetadataHandle,
}

pub(super) struct MetadataHandle {
    pub(super) range: Range<usize>,
    pub(super) checksum: u32,
}

impl Footer {
    pub(super) fn append(&self, output: &mut Vec<u8>) -> Result<(), SstError> {
        let start = output.len();
        output.extend_from_slice(MAGIC);
        output.put_u16_le(self.version);
        output.put_u16_le(0);
        for handle in [&self.index, &self.filter] {
            output.put_u64_le(handle.range.start as u64);
            output.put_u32_le(wire::u32_len(handle.range.len())?);
            output.put_u32_le(handle.checksum);
        }
        output.put_u32_le(0);
        wire::append_checksum(output, start);
        Ok(())
    }

    pub(super) fn read(bytes: &Bytes) -> Result<Self, SstError> {
        if bytes.len() > MAX_SST_BYTES {
            return Err(SstError::SizeLimit {
                section: "encoded table",
                limit: MAX_SST_BYTES,
            });
        }
        let end = bytes
            .len()
            .checked_sub(FOOTER_BYTES)
            .ok_or(SstError::Format("missing table footer"))?;
        let mut footer = wire::checked_section(bytes.slice(end..), "footer", None)?;
        let version = read_header(&mut footer)?;
        let index = read_handle(&mut footer)?;
        let filter = read_handle(&mut footer)?;
        if footer.try_get_u32_le()? != 0
            || index.range.start == 0
            || index.range.end != filter.range.start
            || filter.range.end != end
        {
            return Err(SstError::Format("invalid table metadata layout"));
        }
        Ok(Self {
            version,
            index,
            filter,
        })
    }
}

fn read_header(input: &mut Bytes) -> Result<u16, SstError> {
    if wire::take(input, MAGIC.len())?.as_ref() != MAGIC {
        return Err(SstError::Format("invalid table magic"));
    }
    let version = input.try_get_u16_le()?;
    if version != VERSION_V1 && version != VERSION_V2 {
        return Err(SstError::Version(version));
    }
    if input.try_get_u16_le()? != 0 {
        return Err(SstError::Format("nonzero reserved footer field"));
    }
    Ok(version)
}

fn read_handle(input: &mut Bytes) -> Result<MetadataHandle, SstError> {
    let offset = input.try_get_u64_le()?;
    let len = u64::from(input.try_get_u32_le()?);
    let end = offset
        .checked_add(len)
        .filter(|&end| end <= MAX_SST_BYTES as u64)
        .ok_or(SstError::Format("table metadata handle is out of range"))?;
    if len <= wire::CRC_BYTES as u64 {
        return Err(SstError::Format("empty metadata section"));
    }
    let start = usize::try_from(offset).map_err(|_| SstError::Format("section offset overflow"))?;
    let end = usize::try_from(end).map_err(|_| SstError::Format("section end overflow"))?;
    let checksum = input.try_get_u32_le()?;
    Ok(MetadataHandle {
        range: start..end,
        checksum,
    })
}
