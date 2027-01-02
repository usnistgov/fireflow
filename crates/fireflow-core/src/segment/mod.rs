pub mod read;
pub(crate) mod write;

use crate::text::keywords::{
    Beginanalysis, Begindata, Beginstext, Endanalysis, Enddata, Endstext, ValueToStdKey,
};
use crate::types::ascii_uint::UintZeroPad20;

use crc_fast::CrcAlgorithm;
use fireflow_types::offset::{AbsoluteOffset, NBytes};
use fireflow_types::segment::{AnalysisSegmentId, DataSegmentId, SupplementalTextSegmentId};

use std::num::ParseIntError;
use std::str::FromStr;

/// Operations to obtain optional segment from TEXT keywords
pub trait KeyedOffsets: Sized + Copy {
    type B: ValueToStdKey<Index = ()> + Into<UintZeroPad20> + FromStr<Err = ParseIntError>;
    type E: ValueToStdKey<Index = ()> + Into<UintZeroPad20> + FromStr<Err = ParseIntError>;
}

impl KeyedOffsets for AnalysisSegmentId {
    type B = Beginanalysis;
    type E = Endanalysis;
}

impl KeyedOffsets for DataSegmentId {
    type B = Begindata;
    type E = Enddata;
}

impl KeyedOffsets for SupplementalTextSegmentId {
    type B = Beginstext;
    type E = Endstext;
}

/// The length of the current dataset in bytes.
///
/// For files with one dataset, this will be exactly equal to the file length;
/// this is 99% of files. For files with multiple datasets via $NEXTDATA, this
/// will be the length of the current individual dataset.
pub type DatasetLen = NBytes;

/// The absolute beginning offset of the current dataset in bytes.
///
/// This will be zero except in files with multiple datasets for all but the
/// first dataset.
pub type DatasetBegin = AbsoluteOffset;

/// The CRC algorithm to use for FCS files.
///
/// CRC-16/KERMIT is the same thing as CRC-16/CCITT (but not the same as
/// CRC-16/CCITT-FALSE, which is often confused with CCITT). See
/// https://reveng.sourceforge.io/crc-catalogue/all.htm
pub(crate) const FCS_CRC: CrcAlgorithm = CrcAlgorithm::Crc16Kermit;

/// The number of bytes for the CRC word at the end of an FCS dataset.
pub(crate) const CRC_LEN: u8 = 8;
