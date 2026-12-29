//! A bounded tail can travel in the conditional root write. External blocks
//! are immutable and belong to one candidate revision. This also
//! lets the sweep distinguish abandoned PUTs from in-flight publications.
use super::*;
use hashlink::LinkedHashMap;
use object_store::{GetOptions, PutMode, PutOptions, UpdateVersion};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Mutex;

pub(super) const MAX_BLOCK: usize = 64 << 20;
const MAX_HEADER: usize = 16 << 20;
const MAX_ROOT: usize = 16 << 20;

#[derive(Clone, Serialize, Deserialize, Debug)]
pub(super) struct Block {
    pub rev: u64,
    pub digest: String,
    pub header_hash: String,
    pub header_len: u64,
    pub size: u64,
    pub sealed: bool,
    /// The whole block, until a copy at its path is known to be durable.
    pub inline: Bytes,
}

/// The digest covers every byte. Where those bytes live is not identity.
impl PartialEq for Block {
    fn eq(&self, other: &Self) -> bool {
        self.rev == other.rev && self.digest == other.digest && self.sealed == other.sealed
    }
}

#[derive(Default, Clone, Serialize, Deserialize)]
pub(super) struct Root {
    pub rev: u64,
    pub blocks: Vec<Block>,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub(super) struct Row {
    pub key: String,
    pub id: String,
    pub generation: u64,
    pub offset: u64,
    pub expected: Option<u64>,
    pub length: u64,
    pub hash: [u8; 32],
}

impl Row {
    pub fn receipt(&self) -> Receipt {
        Receipt {
            request_id: self.id.clone(),
            generation: self.generation,
            offset: self.offset,
            length: self.length,
            total_length: self.offset + self.length,
        }
    }
    pub fn verify(&self, bytes: &[u8]) -> Result<(), ProxyError> {
        if bytes.len() as u64 != self.length || <[u8; 32]>::from(Sha256::digest(bytes)) != self.hash
        {
            return Err(ProxyError::Corrupt);
        }
        Ok(())
    }
}

pub(super) type Contents = Vec<(Row, Bytes)>;
pub(super) type Version = Option<UpdateVersion>;

/// Size of the block these rows encode to, before hashing or copying them.
pub(super) fn encoded_len(rows: &[(Row, Bytes)]) -> Result<usize, ProxyError> {
    let mut len = 8;
    for (row, payload) in rows {
        let header = bincode::serialized_size(row).map_err(|_| ProxyError::Corrupt)?;
        len += header as usize + payload.len();
    }
    Ok(len)
}

#[derive(Clone)]
pub(super) struct Storage {
    pub service: Arc<AppendService>,
    pub prefix: String,
    pub headers: Arc<Headers>,
}

/// Memory for the headers of recently used external blocks.
const HEADERS: usize = 16 << 20;

/// Another process can replace the tail or merge blocks, and then all are read again.
#[derive(Default)]
pub(super) struct Headers(Mutex<(usize, LinkedHashMap<String, Bytes>)>);

impl Headers {
    fn get(&self, block: &Block) -> Option<Bytes> {
        self.0.lock().unwrap().1.to_back(&block.digest).cloned()
    }

    /// Takes the first part of a block. The copy lets go of the rest.
    fn insert(&self, block: &Block, data: &[u8]) {
        let header = Bytes::copy_from_slice(&data[..block.header_len as usize]);
        let (size, headers) = &mut *self.0.lock().unwrap();
        *size += header.len();
        let old = headers.insert(block.digest.clone(), header);
        *size -= old.map_or(0, |old| old.len());
        while *size > HEADERS {
            let Some((_, old)) = headers.pop_front() else {
                break;
            };
            *size -= old.len();
        }
    }
}

impl Storage {
    fn head(&self) -> object_store::path::Path {
        self.service.location(&format!("{}/head", self.prefix))
    }
    pub fn path(&self, block: &Block) -> String {
        format!("{}/blocks/{:020}-{}", self.prefix, block.rev, block.digest)
    }

    /// Returns nothing when the root still has the `known` version.
    pub async fn load(
        &self,
        known: Option<&UpdateVersion>,
    ) -> Result<Option<(Root, Version)>, ProxyError> {
        let options = GetOptions {
            if_none_match: known.and_then(|v| v.e_tag.clone()),
            ..Default::default()
        };
        let object = match self.service.store.get_opts(&self.head(), options).await {
            Ok(obj) => obj,
            Err(object_store::Error::NotModified { .. }) if known.is_some() => return Ok(None),
            Err(object_store::Error::NotFound { .. }) => return Ok(Some((Root::default(), None))),
            Err(_) => return Err(ProxyError::Backend),
        };
        let version = UpdateVersion {
            e_tag: object.meta.e_tag.clone(),
            version: object.meta.version.clone(),
        };
        let data = crate::read_bounded(object, MAX_ROOT).await?;
        if version.e_tag.is_none()
            || data.len() < 32
            || Sha256::digest(&data[32..])[..] != data[..32]
        {
            return Err(ProxyError::Corrupt);
        }
        use bincode::Options as _;
        let root: Root = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(MAX_ROOT as u64)
            .deserialize(&data[32..])
            .map_err(|_| ProxyError::Corrupt)?;
        if root.rev == 0
            || root.blocks.is_empty()
            || root.blocks.iter().any(|b| {
                !append_core::valid_digest(&b.digest)
                    || !append_core::valid_digest(&b.header_hash)
                    || (!b.inline.is_empty()
                        && (b.inline.len() as u64 != b.size || digest_hex(&b.inline) != b.digest))
                    || b.rev == 0
                    || b.rev > root.rev
                    || b.header_len > MAX_HEADER as u64
                    || b.header_len >= b.size
                    || b.size > (MAX_BLOCK + MAX_HEADER) as u64
            })
        {
            return Err(ProxyError::Corrupt);
        }
        Ok(Some((root, Some(version))))
    }

    pub async fn publish(&self, root: &Root, previous: Version) -> Result<Version, ProxyError> {
        let mut data = vec![0; 32];
        bincode::serialize_into(&mut data, root).map_err(|_| ProxyError::Corrupt)?;
        if data.len() > MAX_ROOT {
            return Err(ProxyError::Full);
        }
        let hash = Sha256::digest(&data[32..]);
        data[..32].copy_from_slice(&hash);
        let mode = previous.map_or(PutMode::Create, PutMode::Update);
        let result = self
            .service
            .store
            .put_opts(
                &self.head(),
                Bytes::from(data).into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
            .map_err(|_| ProxyError::Unavailable)?;
        if result.e_tag.is_none() {
            return Err(ProxyError::Unavailable);
        }
        Ok(Some(result.into()))
    }

    pub async fn upload(
        &self,
        rev: u64,
        rows: &[(Row, Bytes)],
        sealed: bool,
        inline_limit: usize,
    ) -> Result<Block, ProxyError> {
        let mut bytes = bincode::serialize(&rows.iter().map(|r| &r.0).collect::<Vec<_>>())
            .map_err(|_| ProxyError::Corrupt)?;
        let header_len = bytes.len();
        let header_hash = digest_hex(&bytes);
        let len: usize = rows.iter().map(|r| r.1.len()).sum();
        if len > MAX_BLOCK || header_len > MAX_HEADER {
            return Err(ProxyError::TooLarge);
        }
        bytes.reserve(len);
        for (_, payload) in rows {
            bytes.extend_from_slice(payload);
        }
        let mut block = Block {
            rev,
            header_len: header_len as u64,
            header_hash,
            digest: digest_hex(&bytes),
            size: bytes.len() as u64,
            sealed,
            inline: Bytes::new(),
        };
        if bytes.len() <= inline_limit {
            block.inline = Bytes::from(bytes);
            return Ok(block);
        }
        self.headers.insert(&block, &bytes);
        self.service
            .put_immutable(&self.path(&block), Bytes::from(bytes))
            .await?;
        Ok(block)
    }
    /// Write an inline block to the path that readers use once it is unloaded.
    pub async fn externalize(&self, block: &Block) -> Result<(), ProxyError> {
        self.headers.insert(block, &block.inline);
        self.service
            .put_immutable(&self.path(block), block.inline.clone())
            .await
    }
    pub async fn range(&self, block: &Block, range: Range<u64>) -> Result<Bytes, ProxyError> {
        if range.end > block.size || range.start >= range.end {
            return Err(ProxyError::Corrupt);
        }
        if !block.inline.is_empty() {
            return Ok(block.inline.slice(range.start as usize..range.end as usize));
        }
        let expected = range.end - range.start;
        let data = self
            .service
            .store
            .get_range(&self.service.location(&self.path(block)), range)
            .await
            .map_err(|_| ProxyError::Backend)?;
        if data.len() as u64 != expected {
            return Err(ProxyError::Corrupt);
        }
        Ok(data)
    }
    fn decode(block: &Block, header: &[u8]) -> Result<Vec<Row>, ProxyError> {
        use bincode::Options;
        if digest_hex(header) != block.header_hash {
            return Err(ProxyError::Corrupt);
        }
        let rows: Vec<Row> = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(MAX_HEADER as u64)
            .deserialize(header)
            .map_err(|_| ProxyError::Corrupt)?;
        let mut size = block.header_len;
        for r in &rows {
            if r.length == 0
                || r.offset.checked_add(r.length).is_none()
                || r.generation == 0
                || r.expected.is_some_and(|v| v != r.offset)
                || validate_object_key(&r.key).is_err()
                || validate_request_id(&r.id).is_err()
            {
                return Err(ProxyError::Corrupt);
            }
            size = size.checked_add(r.length).ok_or(ProxyError::Corrupt)?;
        }
        if size != block.size {
            return Err(ProxyError::Corrupt);
        }
        Ok(rows)
    }
    pub async fn header(&self, block: &Block) -> Result<Vec<Row>, ProxyError> {
        if let Some(header) = self.headers.get(block) {
            return Self::decode(block, &header);
        }
        let header = self.range(block, 0..block.header_len).await?;
        let rows = Self::decode(block, &header)?;
        if block.inline.is_empty() {
            self.headers.insert(block, &header);
        }
        Ok(rows)
    }
    pub async fn contents(&self, block: &Block) -> Result<Contents, ProxyError> {
        let data = self.range(block, 0..block.size).await?;
        if digest_hex(&data) != block.digest {
            return Err(ProxyError::Corrupt);
        }
        let mut pos = block.header_len as usize;
        let mut out = Vec::new();
        for row in Self::decode(block, &data[..pos])? {
            let next = pos + row.length as usize;
            let payload = data.slice(pos..next);
            row.verify(&payload)?;
            out.push((row, payload));
            pos = next;
        }
        Ok(out)
    }
}
