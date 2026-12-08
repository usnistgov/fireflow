use fireflow_types::num::{IntExt as _, ToUsizeExt as _, Usize64Ext as _};
use fireflow_types::offset::{AbsoluteOffset, FileNBytes, NBytes};

use std::fs::File;
#[cfg(test)]
use std::io::Cursor;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::PathBuf;

pub type BufFileReader = BufFileReader_<File>;

/// A reader for an FCS file with cached file length and position.
///
/// Including the length and position can help reduce syscalls. They also make
/// the API easier to use.
pub struct BufFileReader_<R> {
    /// The reader itself.
    reader: BufReader<R>,
    /// The length of the file.
    ///
    /// Using a fixed value here assumes the file length will not change at
    /// all while being read. This program will not do this by design. All the
    /// API functions are explicitly read or write only, and there is no
    /// concurrency.
    ///
    /// If another process changes the file length, this program has no control
    /// over it but will throw an error for cases where the real length is
    /// shorter than expected (ie not enough bytes).
    file_len: FileNBytes,
    /// The current position of the cursor in the file.
    ///
    /// Used for relative seeking which can avoid syscall overhead. This is
    /// useful for cases when seeking to a new offset remains in the same
    /// buffer.
    ///
    /// This can never be equal to or greater than [`Self::file_len`].
    pos: AbsoluteOffset,
}

impl<R: Read> Read for BufFileReader_<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.reader.read(buf)?;
        self.advance_pos(n)
    }

    fn read_vectored(&mut self, bufs: &mut [io::IoSliceMut<'_>]) -> io::Result<usize> {
        let n = self.reader.read_vectored(bufs)?;
        self.advance_pos(n)
    }

    fn read_to_end(&mut self, buf: &mut Vec<u8>) -> io::Result<usize> {
        let n = self.reader.read_to_end(buf)?;
        self.advance_pos(n)
    }

    fn read_to_string(&mut self, buf: &mut String) -> io::Result<usize> {
        let n = self.reader.read_to_string(buf)?;
        self.advance_pos(n)
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<()> {
        self.reader.read_exact(buf)?;
        let _ = self.advance_pos(buf.len())?;
        Ok(())
    }
}

impl<R: Seek> Seek for BufFileReader_<R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let err = io::Error::from(io::ErrorKind::InvalidInput);
        let new_pos = match pos {
            SeekFrom::Current(p) => self.pos.0.checked_add_signed(p).ok_or(err)?,
            SeekFrom::End(p) => self.file_len.0.checked_add_signed(p).ok_or(err)?,
            SeekFrom::Start(p) => p,
        };
        self.seek_to(new_pos.into())?;
        Ok(new_pos)
    }
}

impl BufFileReader {
    pub(crate) fn open(p: &PathBuf) -> io::Result<Self> {
        let file = File::options().read(true).open(p)?;
        let m = file.metadata()?;
        Ok(Self {
            file_len: FileNBytes(m.len()),
            reader: BufReader::new(file),
            pos: AbsoluteOffset::default(),
        })
    }

    pub(crate) fn file_len(&self) -> FileNBytes {
        self.file_len
    }

    pub(crate) fn pos(&self) -> AbsoluteOffset {
        self.pos
    }

    pub(crate) fn remaining_bytes(&self) -> NBytes {
        self.file_len
            .checked_bytes_from(self.pos)
            .expect("position is always less than file length")
    }

    pub(crate) fn read_exact_owned(&mut self, n: NBytes) -> io::Result<Vec<u8>> {
        read_exact_owned(self, n)
    }

    pub(crate) fn read_to_end_checked(&mut self, n: NBytes, buf: &mut Vec<u8>) -> io::Result<()> {
        read_to_end_checked(self, n, buf)
    }
}

#[cfg(test)]
impl<'a> BufFileReader_<Cursor<&'a [u8]>> {
    pub(crate) fn open_bytes(bs: &'a [u8]) -> Self {
        Self {
            file_len: FileNBytes(bs.len().to_u64()),
            reader: BufReader::new(Cursor::new(bs)),
            pos: AbsoluteOffset(0),
        }
    }
}

impl<R> BufFileReader_<R> {
    pub(crate) fn seek_to(&mut self, new_pos: AbsoluteOffset) -> io::Result<()>
    where
        R: Seek,
    {
        if let Some(delta) = new_pos.0.checked_signed_diff(self.pos.0)
            && self.file_len.contains(&new_pos)
        {
            self.reader.seek_relative(delta)?;
            self.pos = new_pos;
            Ok(())
        } else {
            // TODO uninformative error, but this should also be very rare
            Err(io::Error::from(io::ErrorKind::InvalidInput))
        }
    }

    fn advance_pos(&mut self, n: usize) -> io::Result<usize> {
        self.pos.0.add_asn_yolo(&n.to_u64());
        if self.file_len.contains(&self.pos) {
            Ok(n)
        } else {
            let msg = "file was changed on disk and is now longer than when initially read";
            Err(io::Error::other(msg))
        }
    }
}

/// Like [`Read::read_exact`] but returns an owned vector.
pub(crate) fn read_exact_owned<R: Read>(h: &mut R, n: NBytes) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(n.0.to_usize());
    read_to_end_checked(h, n, &mut buf)?;
    Ok(buf)
}

/// Like [`Read::read_to_end`] but checks that we actually read the full amount.
pub(crate) fn read_to_end_checked<R: Read>(
    h: &mut R,
    n: NBytes,
    buf: &mut Vec<u8>,
) -> io::Result<()> {
    h.take(n.0).read_to_end(buf)?;
    if buf.len() == n.0.to_usize() {
        Ok(())
    } else {
        Err(io::ErrorKind::UnexpectedEof.into())
    }
}
