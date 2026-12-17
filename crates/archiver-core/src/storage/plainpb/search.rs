use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::Path;
use std::time::SystemTime;

use archiver_proto::epics_event::PayloadInfo;
use prost::Message;

use crate::storage::plainpb::codec;
use crate::types::ArchDbType;

use super::reader::decode_sample;

/// Binary search within a PB file to find the position of the first sample
/// at or after the given timestamp.
///
/// Returns the byte offset into the file where the matching line starts,
/// or None if all samples are before the target time.
pub fn binary_search_pb_file(path: &Path, target: SystemTime) -> anyhow::Result<Option<u64>> {
    let file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::new(file);

    // Read header to get year and dbr_type.
    let mut header_line = Vec::new();
    reader.read_until(codec::NEWLINE, &mut header_line)?;
    if header_line.last() == Some(&codec::NEWLINE) {
        header_line.pop();
    }
    let header_bytes = codec::unescape(&header_line);
    let payload_info = PayloadInfo::decode(header_bytes.as_slice())?;
    let year = payload_info.year;
    let dbr_type = ArchDbType::from_i32(payload_info.r#type).unwrap_or(ArchDbType::ScalarDouble);

    let data_start = reader.stream_position()?;

    if data_start >= file_len {
        return Ok(None);
    }

    let mut low = data_start;
    let mut high = file_len;
    let mut result: Option<u64> = None;

    while low < high {
        let mid = low + (high - low) / 2;
        // The first line starting at or after `mid` begins just past the
        // first newline at or after `mid - 1` (Java LineByteStream);
        // `data_start - 1` is the header's own newline.
        reader.seek(SeekFrom::Start(mid - 1))?;
        reader.read_until(codec::NEWLINE, &mut Vec::new())?;

        let line_start = reader.stream_position()?;
        if line_start >= file_len {
            high = mid;
            continue;
        }

        let mut line = Vec::new();
        let bytes_read = reader.read_until(codec::NEWLINE, &mut line)?;
        if bytes_read == 0 {
            high = mid;
            continue;
        }
        if line.last() == Some(&codec::NEWLINE) {
            line.pop();
        }
        if line.is_empty() {
            high = mid;
            continue;
        }

        let raw = codec::unescape(&line);
        match decode_sample(dbr_type, year, &raw) {
            Ok(sample) => {
                if sample.timestamp >= target {
                    result = Some(line_start);
                    high = mid;
                } else {
                    low = reader.stream_position()?;
                }
            }
            Err(_) => {
                // Corrupted line — skip forward.
                low = reader.stream_position()?;
            }
        }
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use crate::storage::partition::PartitionGranularity;
    use crate::storage::plainpb::PlainPbStoragePlugin;
    use crate::storage::traits::StoragePlugin;
    use crate::types::{ArchDbType, ArchiverSample, ArchiverValue};

    /// Samples 7 s apart keep every line the same length, so the search
    /// lands exactly on line starts; the reader must still begin at the
    /// first sample at or after `from` for every `from`.
    #[tokio::test]
    async fn get_data_starts_at_first_sample_at_or_after_from() {
        // 2024-06-15 10:00:00 UTC, the start of an hour partition.
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_718_445_600);
        let end = t0 + Duration::from_secs(3599);
        for n in [3u64, 6, 7, 16, 40, 101] {
            let dir = tempfile::tempdir().unwrap();
            let plugin = PlainPbStoragePlugin::new(
                "STS",
                dir.path().to_path_buf(),
                PartitionGranularity::Hour,
            );
            let times: Vec<SystemTime> = (0..n).map(|i| t0 + Duration::from_secs(7 * i)).collect();
            for (i, ts) in times.iter().enumerate() {
                let sample = ArchiverSample::new(*ts, ArchiverValue::ScalarDouble(i as f64));
                plugin
                    .append_event("SEARCH:PV", ArchDbType::ScalarDouble, &sample)
                    .await
                    .unwrap();
            }
            plugin.flush_writes().await.unwrap();

            for offset in 0..=7 * n {
                let from = t0 + Duration::from_secs(offset);
                let Some(&expected) = times.iter().find(|ts| **ts >= from) else {
                    continue;
                };
                let mut streams = plugin.get_data("SEARCH:PV", from, end).await.unwrap();
                assert_eq!(streams.len(), 1);
                let first = streams[0].next_event().unwrap().map(|s| s.timestamp);
                assert_eq!(
                    first,
                    Some(expected),
                    "n={n}, from=t0+{offset}s: first sample read"
                );
            }
        }
    }
}
