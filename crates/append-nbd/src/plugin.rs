//! Shared Linux nbdkit server. See [`export_nbdkit!`](crate::export_nbdkit).
use crate::Volume;
use anyhow::{ensure, Context};
use nbdkit::{Error, Flags, FuaFlags, Result, Server, ThreadModel};
use s3_proxy_client::append::AppendClient;
use std::{
    marker::PhantomData,
    sync::{Mutex, OnceLock},
    time::Duration,
};
use tokio::runtime::{Builder, Runtime};

#[derive(Default)]
struct Config {
    endpoint: Option<String>,
    namespace: Option<String>,
    name: Option<String>,
    create_size: Option<u64>,
    cache: Option<usize>,
    batch_us: Option<u64>,
    allow_http: bool,
}

static CONFIG: Mutex<Option<Config>> = Mutex::new(None);
static EXPORT: OnceLock<(Runtime, Volume)> = OnceLock::new();

fn invalid(message: impl ToString) -> Error {
    Error::new(libc::EINVAL, message.to_string())
}

fn io_error(error: anyhow::Error) -> Error {
    Error::new(libc::EIO, format!("{error:#}"))
}

fn start(config: Config, default_namespace: &str) -> anyhow::Result<(Runtime, Volume)> {
    let endpoint = config.endpoint.context("endpoint is required")?;
    let name = config.name.context("volume is required")?;
    let mut builder = AppendClient::builder(endpoint.parse()?).allow_http(config.allow_http);
    if let Some(token) = std::env::var_os("APPEND_BEARER_TOKEN") {
        builder = builder.bearer_token(
            token
                .into_string()
                .map_err(|_| anyhow::anyhow!("invalid token encoding"))?,
        );
    }
    let wait = config.batch_us.unwrap_or(200);
    ensure!(wait <= 100_000, "batch-us must be between 0 and 100000");
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let volume = runtime.block_on(Volume::open(
        builder.build()?,
        config.namespace.as_deref().unwrap_or(default_namespace),
        &name,
        config.create_size,
        config.cache.unwrap_or(64 * 1024 * 1024),
        Duration::from_micros(wait),
    ))?;
    Ok((runtime, volume))
}

#[doc(hidden)]
pub trait Profile: 'static {
    const NAME: &'static str;
    const DEFAULT_NAMESPACE: &'static str;
}

#[doc(hidden)]
pub struct Disk<P> {
    runtime: &'static Runtime,
    volume: &'static Volume,
    profile: PhantomData<P>,
}

impl<P: Profile> Server for Disk<P> {
    fn name() -> &'static str {
        P::NAME
    }
    fn config_help() -> Option<&'static str> {
        Some("endpoint=ORIGIN volume=NAME [namespace=NAME] [create-size=SIZE] [cache=SIZE] [batch-us=MICROSECONDS] [allow-http=true]")
    }
    fn config(key: &str, value: &str) -> Result<()> {
        let mut settings = CONFIG.lock().unwrap();
        let config = settings.get_or_insert_with(Config::default);
        match key {
            "endpoint" => config.endpoint = Some(value.into()),
            "namespace" => config.namespace = Some(value.into()),
            "volume" => config.name = Some(value.into()),
            "create-size" => {
                config.create_size = Some(nbdkit::parse_size(value)?.try_into().map_err(invalid)?)
            }
            "cache" => config.cache = Some(nbdkit::parse_size(value)?.try_into().map_err(invalid)?),
            "batch-us" => config.batch_us = Some(value.parse().map_err(invalid)?),
            "allow-http" => config.allow_http = value.parse().map_err(invalid)?,
            _ => return Err(invalid(format!("unknown parameter {key}"))),
        }
        Ok(())
    }

    fn after_fork() -> Result<()> {
        let config = CONFIG.lock().unwrap().take().unwrap_or_default();
        EXPORT
            .set(start(config, P::DEFAULT_NAMESPACE).map_err(io_error)?)
            .map_err(|_| invalid("export already started"))
    }
    fn open(_readonly: bool) -> Result<Box<dyn Server>> {
        let (runtime, volume) = EXPORT.get().ok_or_else(|| invalid("export unavailable"))?;
        Ok(Box::new(Self {
            runtime,
            volume,
            profile: PhantomData,
        }))
    }
    fn thread_model() -> Result<ThreadModel> {
        Ok(ThreadModel::Parallel)
    }
    fn get_size(&self) -> Result<i64> {
        Ok(self.volume.size() as i64)
    }
    fn can_fua(&self) -> Result<FuaFlags> {
        Ok(FuaFlags::Native)
    }
    fn can_multi_conn(&self) -> Result<bool> {
        Ok(true)
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        self.runtime
            .block_on(self.volume.read_at(offset, buf))
            .map_err(io_error)
    }
    fn write_at(&self, buf: &[u8], offset: u64, _: Flags) -> Result<()> {
        self.runtime
            .block_on(self.volume.write_at(offset, buf))
            .map_err(io_error)
    }
    fn flush(&self) -> Result<()> {
        self.runtime.block_on(self.volume.flush()).map_err(io_error)
    }
    fn zero(&self, count: u32, offset: u64, _: Flags) -> Result<()> {
        self.runtime
            .block_on(self.volume.zero(offset, count))
            .map_err(io_error)
    }
    fn trim(&self, count: u32, offset: u64, flags: Flags) -> Result<()> {
        self.zero(count, offset, flags)
    }
}

/// Export the nbdkit C entry point from a Linux cdylib that depends on nbdkit 0.3.
/// The first argument is the plugin name and the second is the default namespace.
#[macro_export]
macro_rules! export_nbdkit {
    ($name:literal, $namespace:expr) => {
        struct Export;
        impl $crate::plugin::Profile for Export {
            const NAME: &'static str = $name;
            const DEFAULT_NAMESPACE: &'static str = $namespace;
        }
        type Disk = $crate::plugin::Disk<Export>;
        ::nbdkit::plugin!(Disk {
            config,
            after_fork,
            thread_model,
            can_fua,
            can_multi_conn,
            write_at,
            flush,
            zero,
            trim
        });
    };
}
