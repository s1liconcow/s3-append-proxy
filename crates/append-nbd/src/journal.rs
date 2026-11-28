use crate::index::{Blob, Index, Record, INLINE_LIMIT};
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use s3_proxy_client::append::{AppendClient, Error};
use std::{sync::Arc, time::Duration};

// Roll before the append service's per-object receipt/manifest limit. Pages
// are located by sequence, so a crashed writer never has to publish a link.
const RECORDS_PER_PAGE: u64 = 64;
const MAX_HEADER: usize = 16 * 1024;
const MAX_PAGE_BYTES: u64 = RECORDS_PER_PAGE * (MAX_HEADER + INLINE_LIMIT) as u64;
const FORMAT: &[u8; 8] = b"S3AKVOL1";

pub(crate) struct Journal {
    client: AppendClient,
    base: String,
    pub sequence: u64,
    offset: u64,
}

fn page(base: &str, sequence: u64) -> String {
    format!("{base}/journal/{:016x}", sequence / RECORDS_PER_PAGE)
}

fn data_key(base: &str, writer: &str, sequence: u64) -> String {
    format!("{base}/data/{writer}/{sequence:016x}")
}

fn validate_component(label: &str, value: &str) -> Result<()> {
    ensure!(
        !value.is_empty()
            && !matches!(value, "." | "..")
            && value.len() <= 128
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b)),
        "{label} must be a 1–128 character ASCII name using letters, digits, dots, underscores, or hyphens, excluding . and .."
    );
    Ok(())
}

async fn put(client: &AppendClient, key: &str, id: &str, body: Bytes, offset: u64) -> Result<()> {
    // A committed request can lose its reply. Keep the full append intent
    // identical on every attempt, including the expected offset.
    for attempt in 0..4 {
        match client.append(key, id, body.clone(), Some(offset)).await {
            Ok(_) => return Ok(()),
            Err(error) => {
                let retry = match &error {
                    Error::Status(code) => {
                        code.is_server_error() || matches!(code.as_u16(), 408 | 429)
                    }
                    Error::Transport(_) | Error::Timeout | Error::Response => true,
                    _ => false,
                };
                if !retry || attempt == 3 {
                    return Err(error).with_context(|| format!("append {key} at {offset}"));
                }
                tokio::time::sleep(Duration::from_millis(10 << attempt)).await;
            }
        }
    }
    unreachable!()
}

impl Journal {
    pub async fn open(
        client: AppendClient,
        namespace: &str,
        name: &str,
        create_size: Option<u64>,
        writer: &str,
    ) -> Result<(Self, Index, u64)> {
        validate_component("namespace", namespace)?;
        validate_component("volume", name)?;
        let base = format!("{namespace}/volumes/v1/{name}");
        let header_key = format!("{base}/format");
        if let Some(size) = create_size {
            validate_size(size)?;
            let mut header = FORMAT.to_vec();
            header.extend_from_slice(&size.to_be_bytes());
            // Unique creation intent: create must fail if a volume with this
            // name already exists, including when its geometry is identical.
            put(&client, &header_key, writer, header.into(), 0).await?;
        }
        let header_length = client
            .length(&header_key)
            .await?
            .context("volume does not exist")?;
        ensure!(header_length == 16, "invalid volume header length");
        let header = client.read_range(&header_key, 0..16).await?;
        ensure!(&header[..8] == FORMAT, "unsupported volume format");
        let size = u64::from_be_bytes(header[8..].try_into()?);
        validate_size(size)?;

        let mut index = Index::default();
        let mut journal = Self {
            client,
            base,
            sequence: 0,
            offset: 0,
        };
        loop {
            let key = page(&journal.base, journal.sequence);
            let Some(length) = journal.client.length(&key).await? else {
                break;
            };
            ensure!(
                (1..=MAX_PAGE_BYTES).contains(&length),
                "invalid journal page size"
            );
            let body = journal.client.read_range(&key, 0..length).await?;
            let mut remaining = body.as_ref();
            let mut count = 0;
            while !remaining.is_empty() {
                ensure!(count < RECORDS_PER_PAGE, "too many records in journal page");
                let newline = remaining
                    .iter()
                    .take(MAX_HEADER)
                    .position(|&byte| byte == b'\n')
                    .context("invalid or incomplete journal header")?;
                let record: Record = serde_json::from_slice(&remaining[..newline])
                    .context("invalid volume journal")?;
                let length = record.validate(journal.sequence, size)?;
                let header = newline + 1;
                let frame = header + record.inline;
                remaining = remaining
                    .get(frame..)
                    .context("incomplete inline payload")?;
                let blob = journal.blob(&record, header, length);
                index.apply(&record.changes, &blob);
                journal.advance(frame)?;
                count += 1;
            }
            if count < RECORDS_PER_PAGE {
                break;
            }
        }
        // Winning this CAS fences every writer still holding the previous
        // position, even if its process was suspended during a payload upload.
        journal
            .publish(
                &Record {
                    sequence: journal.sequence,
                    writer: writer.to_owned(),
                    changes: vec![],
                    inline: 0,
                },
                Bytes::new(),
                size,
            )
            .await?;
        Ok((journal, index, size))
    }

    fn blob(&self, record: &Record, header: usize, length: usize) -> Arc<Blob> {
        let (key, start) = if record.inline > 0 {
            (page(&self.base, self.sequence), self.offset + header as u64)
        } else {
            (data_key(&self.base, &record.writer, self.sequence), 0)
        };
        Arc::new(Blob {
            sequence: self.sequence,
            key,
            start,
            length,
        })
    }

    pub async fn publish(
        &mut self,
        record: &Record,
        payload: Bytes,
        size: u64,
    ) -> Result<Arc<Blob>> {
        let length = record.validate(self.sequence, size)?;
        ensure!(
            length == payload.len(),
            "journal and payload lengths differ"
        );
        let mut frame = serde_json::to_vec(record)?;
        frame.push(b'\n');
        ensure!(
            frame.len() <= MAX_HEADER,
            "journal header exceeds page budget"
        );
        let blob = self.blob(record, frame.len(), length);
        if record.inline > 0 {
            // A small group and its extent metadata commit in one HTTP append.
            frame.extend_from_slice(&payload);
        } else if !payload.is_empty() {
            put(&self.client, &blob.key, "payload", payload, 0).await?;
        }
        let key = page(&self.base, self.sequence);
        let id = format!("{}-{:016x}", record.writer, self.sequence);
        let frame_size = frame.len();
        put(&self.client, &key, &id, frame.into(), self.offset).await?;
        self.advance(frame_size)?;
        Ok(blob)
    }

    fn advance(&mut self, length: usize) -> Result<()> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("volume journal exhausted")?;
        self.offset = if self.sequence.is_multiple_of(RECORDS_PER_PAGE) {
            0
        } else {
            self.offset + length as u64
        };
        Ok(())
    }
}

fn validate_size(size: u64) -> Result<()> {
    if size < 4096 || size > i64::MAX as u64 || !size.is_multiple_of(4096) {
        bail!("volume size must be a positive 4 KiB multiple representable by NBD");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_component;

    #[test]
    fn namespace_and_volume_each_occupy_one_object_key_component() {
        for invalid in [
            "",
            ".",
            "..",
            "two/parts",
            "with space",
            "ü",
            &"a".repeat(129),
        ] {
            assert!(
                validate_component("namespace", invalid).is_err(),
                "{invalid:?}"
            );
        }
        for valid in ["data-1", "disk_0.v1", &"a".repeat(128)] {
            assert!(validate_component("namespace", valid).is_ok(), "{valid:?}");
        }
    }
}
