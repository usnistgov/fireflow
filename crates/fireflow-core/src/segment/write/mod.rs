//! Types and methods to deal with offsets when writing FCS files.

pub(crate) mod offsets;

pub(crate) use self::offsets::{HeaderOffsetsToWrite, OffsetsToWrite, TEXTOffsetsToWrite};

use super::FCS_CRC;

use crate::types::ascii_uint::{UintSpacePad8, UintZeroPad20};

use crc_fast::Digest;
use fireflow_types::config::{ComputeWriteCRC, ConfigFlag as _};
use fireflow_types::keywords::Version;
use fireflow_types::segment::{
    AnalysisSegmentId, DataSegmentId, OffsetsFromHeader, OffsetsFromTEXT, OtherSegmentId,
    PrimaryTextSegmentId, SupplementalTextSegmentId,
};

use std::io::{self, Write as _};

/// The live CRC of the file as it is being written.
pub struct WriteFCSDigest {
    digest: Digest,
    compute_digest: ComputeWriteCRC,
    is_2_0: bool,
}

pub(crate) type PrimaryTextOffsetsToWrite = HeaderOffsetsToWrite<PrimaryTextSegmentId>;
pub(crate) type SupplementalTextOffsetsToWrite = TEXTOffsetsToWrite<SupplementalTextSegmentId>;

type DataOffsetsToWrite<S, T> = OffsetsToWrite<DataSegmentId, S, T>;
pub(crate) type HeaderDataOffsetsToWrite = DataOffsetsToWrite<OffsetsFromHeader, UintSpacePad8>;
pub(crate) type TEXTDataOffsetsToWrite = DataOffsetsToWrite<OffsetsFromTEXT, UintZeroPad20>;

type AnalysisOffsetsToWrite<S, T> = OffsetsToWrite<AnalysisSegmentId, S, T>;
pub(crate) type HeaderAnalysisOffsetsToWrite =
    AnalysisOffsetsToWrite<OffsetsFromHeader, UintSpacePad8>;
pub(crate) type TEXTAnalysisOffsetsToWrite = AnalysisOffsetsToWrite<OffsetsFromTEXT, UintZeroPad20>;

pub(crate) type OtherOffsetsToWrite<T> = OffsetsToWrite<OtherSegmentId, OffsetsFromHeader, T>;

impl WriteFCSDigest {
    pub(crate) fn new(compute_digest: ComputeWriteCRC, version: Version) -> Self {
        Self {
            digest: Digest::new(FCS_CRC),
            compute_digest,
            is_2_0: version == Version::FCS2_0,
        }
    }

    pub(crate) fn update_and_write<W: io::Write>(
        &mut self,
        h: &mut io::BufWriter<W>,
        bs: &[u8],
    ) -> io::Result<()> {
        self.update(bs);
        h.write_all(bs)
    }

    pub(crate) fn update(&mut self, bs: &[u8]) {
        if !self.is_2_0 && self.compute_digest.is_set() {
            self.digest.update(bs);
        }
    }

    pub(crate) fn write_final<W: io::Write>(&self, h: &mut io::BufWriter<W>) -> io::Result<()> {
        if self.is_2_0 {
            return Ok(());
        }
        let x = if self.compute_digest.is_set() {
            self.digest.finalize()
        } else {
            0
        };
        write!(h, "{x:0>8}")
    }
}
