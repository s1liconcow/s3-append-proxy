use super::oracle::{Job, View, LIMIT, RANGE_END, RANGE_START, SHARED};
use anyhow::{anyhow, ensure, Context, Result};
use axum::http::Uri;
use s3_proxy_client::{
    append::AppendClient,
    btree,
    database::{self, params, Value},
};

pub const NAME: &str = "verification";
pub const LOG: &str = "s3-proxy-client/db/v1/verification";
pub const TOKEN: &str = "verification-fixture";

pub enum Handle {
    Tree(btree::BTree),
    Sql(database::Database),
}

impl Handle {
    pub fn new(endpoint: &Uri, sql: bool) -> Result<Self> {
        let client = AppendClient::builder(endpoint.clone())
            .allow_http(true)
            .bearer_token(TOKEN)
            .build()?;
        Ok(if sql {
            Self::Sql(client.database(NAME)?)
        } else {
            Self::Tree(client.btree(NAME)?)
        })
    }

    pub async fn begin(&mut self) -> Result<Tx<'_>, btree::Error> {
        Ok(match self {
            Self::Tree(tree) => Tx::Tree(tree.begin().await?),
            Self::Sql(db) => Tx::Sql(db.begin().await?),
        })
    }

    pub async fn retry(&mut self) -> Result<bool, btree::Error> {
        match self {
            Self::Tree(tree) => tree.retry_commit().await,
            Self::Sql(db) => db.retry_commit().await,
        }
    }
}

pub enum Tx<'a> {
    Tree(btree::Transaction<'a>),
    Sql(database::Transaction<'a>),
}

impl Tx<'_> {
    pub fn stage(&mut self, job: Job) -> Result<()> {
        let value = [job.token];
        let unique = [128 + job.token];
        match self {
            Self::Tree(tx) => {
                tx.remove(&value);
                tx.insert(&[SHARED], &value);
                tx.insert(&unique, &value);
            }
            Self::Sql(tx) => {
                tx.btree().remove(&value)?;
                tx.btree().insert(&[SHARED], &value)?;
                tx.btree().insert(&unique, &value)?;
                tx.execute(
                    "UPDATE counters SET total = total + ?1",
                    [i64::from(job.token)],
                )?;
            }
        }
        Ok(())
    }

    pub fn view(&self) -> Result<View> {
        match self {
            Self::Tree(tx) => {
                let pairs = |entries: Vec<btree::Entry>| {
                    entries
                        .into_iter()
                        .map(|entry| Ok((byte(&entry.key)?, byte(&entry.value)?)))
                        .collect::<Result<Vec<_>>>()
                };
                Ok(View {
                    items: pairs(tx.scan(None, None, u32::MAX))?,
                    range: pairs(tx.scan(Some(&[RANGE_START]), Some(&[RANGE_END]), LIMIT as u32))?,
                    point: tx.get(&[SHARED]).map(|v| byte(&v)).transpose()?,
                    joined: None,
                })
            }
            Self::Sql(tx) => {
                let items = sql_pairs(
                    tx.query("SELECT key, value FROM shared_btree ORDER BY key", [])?
                        .rows,
                )?;
                let range = sql_pairs(tx.query(
                    "SELECT key, value FROM shared_btree WHERE key >= ?1 AND key < ?2 ORDER BY key LIMIT ?3",
                    params![[RANGE_START].as_slice(), [RANGE_END].as_slice(), LIMIT as i64],
                )?.rows)?;
                let point = tx
                    .query(
                        "SELECT value FROM shared_btree WHERE key = ?1",
                        [[SHARED].as_slice()],
                    )?
                    .rows;
                let point = match point.as_slice() {
                    [] => None,
                    [row] if row.len() == 1 => Some(blob(&row[0])?),
                    _ => return Err(anyhow!("unexpected point lookup: {point:?}")),
                };
                let join = tx.query(
                    "SELECT c.total, b.value FROM counters c JOIN shared_btree b ON c.key = b.key", [],
                )?.rows;
                let [row] = join.as_slice() else {
                    return Err(anyhow!("unexpected join: {join:?}"));
                };
                let [Value::Integer(total), value] = row.as_slice() else {
                    return Err(anyhow!("unexpected join: {row:?}"));
                };
                Ok(View {
                    items,
                    range,
                    point,
                    joined: Some((*total, blob(value)?)),
                })
            }
        }
    }

    pub async fn commit(self) -> Result<(), btree::Error> {
        match self {
            Self::Tree(tx) => tx.commit().await,
            Self::Sql(tx) => tx.commit().await,
        }
    }
}

fn byte(bytes: &[u8]) -> Result<u8> {
    let [value] = bytes else {
        return Err(anyhow!("expected a single byte: {bytes:?}"));
    };
    Ok(*value)
}

fn blob(value: &Value) -> Result<u8> {
    let Value::Blob(bytes) = value else {
        return Err(anyhow!("expected a blob: {value:?}"));
    };
    byte(bytes)
}

fn sql_pairs(rows: Vec<Vec<Value>>) -> Result<Vec<(u8, u8)>> {
    rows.into_iter()
        .map(|row| {
            let [k, v] = row.as_slice() else {
                return Err(anyhow!("expected two columns: {row:?}"));
            };
            Ok((blob(k)?, blob(v)?))
        })
        .collect()
}

pub async fn bootstrap(endpoint: &Uri) -> Result<()> {
    let mut handle = Handle::new(endpoint, true)?;
    let Tx::Sql(tx) = handle.begin().await.context("opening fixture")? else {
        unreachable!()
    };
    tx.execute(
        "CREATE TABLE counters (key BLOB PRIMARY KEY, total INTEGER)",
        [],
    )?;
    ensure!(tx.execute("INSERT INTO counters VALUES (?1, 0)", [[SHARED].as_slice()])? == 1);
    for key in 0..64 {
        tx.btree().insert(&[key], &[key])?;
    }
    tx.commit().await?;
    Ok(())
}
