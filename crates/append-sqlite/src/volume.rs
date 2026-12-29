//! A volume as maintenance uses it. It follows the journal by itself.
use crate::{
    journal::{base, load, publish, replay, At, Gone, Header, State, BLOCK},
    store::{Piece, Store},
};
use anyhow::{ensure, Result};
use bytes::Bytes;
use s3_proxy_client::append::AppendClient;
use std::collections::BTreeMap;

pub struct Volume {
    store: Store,
    pub state: State,
}

impl Volume {
    pub async fn open(client: &AppendClient, name: &str, cache: usize) -> Result<Self> {
        let state = load(client, &base(name), At::Latest).await?;
        ensure!(!state.deleted, "this database was deleted");
        let store = Store::new(client, name, cache);
        Ok(Self { store, state })
    }

    pub fn base(&self) -> &str {
        &self.store.base
    }

    /// Read whole blocks in any order.
    pub async fn read_blocks(&self, blocks: &[u32]) -> Result<Vec<Bytes>> {
        let mut output = vec![0; blocks.len() * BLOCK];
        let pieces = (0..).step_by(BLOCK).map(|target| Piece {
            source: 0,
            target,
            length: BLOCK,
        });
        let wanted = blocks.iter().copied().zip(pieces).collect();
        self.store.read(&self.state, wanted, &mut output).await?;
        let output = Bytes::from(output);
        Ok((0..blocks.len())
            .map(|i| output.slice(i * BLOCK..(i + 1) * BLOCK))
            .collect())
    }

    /// Store one commit at the current position. The blocks go into data objects.
    pub async fn publish(&mut self, header: Header, contents: &BTreeMap<u32, Bytes>) -> Result<()> {
        let at = (self.state.seq, self.state.offset);
        let (client, base) = (&self.store.client, &self.store.base);
        let frame = publish(client, base, at, header, contents, 0, || ()).await?;
        let length = frame.bytes.len();
        self.state.apply(base, &frame.header, frame.head, length);
        self.store.insert(&self.state, contents);
        Ok(())
    }

    /// Move to the latest commit.
    pub async fn refresh(&mut self) -> Result<()> {
        self.follow().await?;
        ensure!(!self.state.deleted, "this database was deleted");
        Ok(())
    }

    /// Like `refresh`, also after the database was deleted.
    pub async fn follow(&mut self) -> Result<()> {
        let (client, base) = (&self.store.client, &self.store.base);
        match replay(client, base, &mut self.state, At::Latest).await {
            // This view is so old that maintenance has removed what follows it.
            Err(error) if error.is::<Gone>() => self.state = load(client, base, At::Latest).await?,
            result => drop(result?),
        }
        Ok(())
    }
}
