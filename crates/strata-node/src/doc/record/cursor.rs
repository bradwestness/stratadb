use super::DocError;

pub(super) struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(super) const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(super) fn finish(self) -> Result<(), DocError> {
        let remaining = self.buf.len() - self.pos;
        if remaining != 0 {
            return Err(DocError::Codec(format!(
                "trailing {remaining} bytes in doc log record"
            )));
        }
        Ok(())
    }

    pub(super) fn read_slice(&mut self, len: usize) -> Result<&'a [u8], DocError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| DocError::Codec("cursor offset overflow".to_owned()))?;
        if end > self.buf.len() {
            return Err(DocError::Codec(
                "unexpected EOF in doc log record".to_owned(),
            ));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub(super) fn read_u8(&mut self) -> Result<u8, DocError> {
        Ok(self.read_slice(1)?[0])
    }

    pub(super) fn read_u16(&mut self) -> Result<u16, DocError> {
        let s = self.read_slice(2)?;
        Ok(u16::from_be_bytes([s[0], s[1]]))
    }

    pub(super) fn read_u32(&mut self) -> Result<u32, DocError> {
        let s = self.read_slice(4)?;
        Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub(super) fn read_u64(&mut self) -> Result<u64, DocError> {
        let s = self.read_slice(8)?;
        Ok(u64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub(super) fn read_i64(&mut self) -> Result<i64, DocError> {
        let s = self.read_slice(8)?;
        Ok(i64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }
}
