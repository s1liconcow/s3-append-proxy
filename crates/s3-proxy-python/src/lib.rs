use std::sync::{Arc, Mutex};

use ouroboros::self_referencing;
use pyo3::{
    create_exception,
    exceptions::{PyException, PyRuntimeError, PyTypeError, PyValueError},
    prelude::*,
    types::{PyBytes, PyFloat, PyInt, PyString, PyTuple},
    IntoPyObjectExt,
};
use s3_proxy_client::{
    append::AppendClient,
    btree::{self, Entry},
    database::{self, Error, SqlError, SqlErrorCode, StatementResult, Value},
};
use tokio::runtime::{Builder, Runtime};

create_exception!(_native, StoreError, PyException);
create_exception!(_native, ConflictError, StoreError);
create_exception!(_native, CommitUnknownError, StoreError);
create_exception!(_native, PendingCommitError, StoreError);
create_exception!(_native, IntegrityError, StoreError);

fn store_error(error: Error) -> PyErr {
    let message = error.to_string();
    match error {
        Error::Conflict => ConflictError::new_err(message),
        Error::CommitUnknown(_) => CommitUnknownError::new_err(message),
        Error::PendingCommit => PendingCommitError::new_err(message),
        Error::Sql(SqlError::SqliteFailure(error, _))
            if error.code == SqlErrorCode::ConstraintViolation =>
        {
            IntegrityError::new_err(message)
        }
        _ => StoreError::new_err(message),
    }
}

#[pyclass(name = "AppendClient", module = "s3_append_proxy._native")]
struct Client {
    client: AppendClient,
    runtime: Arc<Runtime>,
}

#[pymethods]
impl Client {
    #[new]
    #[pyo3(signature = (endpoint, *, bearer_token=None, allow_http=false))]
    fn new(endpoint: &str, bearer_token: Option<&str>, allow_http: bool) -> PyResult<Self> {
        let endpoint = endpoint
            .parse()
            .map_err(|_| PyValueError::new_err("invalid append endpoint"))?;
        let mut builder = AppendClient::builder(endpoint).allow_http(allow_http);
        if let Some(token) = bearer_token {
            builder = builder.bearer_token(token);
        }
        let client = builder
            .build()
            .map_err(|error| StoreError::new_err(error.to_string()))?;
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
        Ok(Self {
            client,
            runtime: Arc::new(runtime),
        })
    }

    fn _btree(&self, name: &str) -> PyResult<Store> {
        let handle = self.client.btree(name).map_err(store_error)?;
        Ok(Store::new(Handle::Tree(handle), self.runtime.clone()))
    }

    fn _database(&self, name: &str) -> PyResult<Store> {
        let handle = self.client.database(name).map_err(store_error)?;
        Ok(Store::new(Handle::Sql(handle), self.runtime.clone()))
    }
}

enum Handle {
    Tree(btree::BTree),
    Sql(database::Database),
}

enum Transaction<'a> {
    Tree(btree::Transaction<'a>),
    Sql(database::Transaction<'a>),
}

// Keep the Rust handle available after its borrowing transaction is consumed,
// including when it retains a pending commit after a lost HTTP response.
#[self_referencing]
struct Active {
    handle: Box<Handle>,
    #[borrows(mut handle)]
    #[not_covariant]
    transaction: Option<Box<Transaction<'this>>>,
}

enum State {
    Idle(Box<Handle>),
    Active(Active),
}

#[pyclass(module = "s3_append_proxy._native")]
struct Store {
    runtime: Arc<Runtime>,
    state: Mutex<Option<State>>,
}

type SqlRows = (Vec<String>, Vec<Py<PyTuple>>);
type SqlOutput = (Option<SqlRows>, Option<usize>, i64);

impl Store {
    fn new(handle: Handle, runtime: Arc<Runtime>) -> Self {
        Self {
            runtime,
            state: Mutex::new(Some(State::Idle(Box::new(handle)))),
        }
    }

    fn with_transaction<R>(
        &mut self,
        run: impl FnOnce(&mut Transaction<'_>) -> PyResult<R>,
    ) -> PyResult<R> {
        match self.state.get_mut().expect("exclusive access") {
            Some(State::Active(active)) => active
                .with_transaction_mut(|tx| run(tx.as_deref_mut().expect("active transaction"))),
            _ => Err(StoreError::new_err("no active transaction")),
        }
    }

    fn with_tree<R>(&mut self, run: impl FnOnce(&mut btree::Transaction<'_>) -> R) -> PyResult<R> {
        self.with_transaction(|tx| match tx {
            Transaction::Tree(tx) => Ok(run(tx)),
            Transaction::Sql(_) => Err(StoreError::new_err("expected a B+ tree transaction")),
        })
    }
}

#[pymethods]
impl Store {
    fn begin(&mut self, py: Python<'_>) -> PyResult<()> {
        let state = self.state.get_mut().expect("exclusive access");
        let handle = match state.take() {
            Some(State::Idle(handle)) => handle,
            active => {
                *state = active;
                return Err(StoreError::new_err("transaction already active"));
            }
        };
        let runtime = &self.runtime;
        let result = py.detach(|| {
            ActiveTryBuilder {
                handle,
                transaction_builder: |handle: &mut Box<Handle>| {
                    runtime.block_on(async {
                        let tx = match handle.as_mut() {
                            Handle::Tree(tree) => Transaction::Tree(tree.begin().await?),
                            Handle::Sql(db) => Transaction::Sql(db.begin().await?),
                        };
                        Ok(Some(Box::new(tx)))
                    })
                },
            }
            .try_build_or_recover()
        });
        match result {
            Ok(active) => {
                *state = Some(State::Active(active));
                Ok(())
            }
            Err((error, heads)) => {
                *state = Some(State::Idle(heads.handle));
                Err(store_error(error))
            }
        }
    }

    fn commit(&mut self, py: Python<'_>) -> PyResult<()> {
        let state = self.state.get_mut().expect("exclusive access");
        let mut active = match state.take() {
            Some(State::Active(active)) => active,
            idle => {
                *state = idle;
                return Ok(());
            }
        };
        let runtime = &self.runtime;
        let result = py.detach(|| {
            active.with_transaction_mut(|tx| {
                runtime.block_on(async {
                    match *tx.take().expect("active transaction") {
                        Transaction::Tree(tx) => tx.commit().await,
                        Transaction::Sql(tx) => tx.commit().await,
                    }
                })
            })
        });
        *state = Some(State::Idle(active.into_heads().handle));
        result.map_err(store_error)
    }

    fn rollback(&mut self) {
        let state = self.state.get_mut().expect("exclusive access");
        *state = match state.take() {
            Some(State::Active(active)) => Some(State::Idle(active.into_heads().handle)),
            idle => idle,
        };
    }

    fn retry_commit(&mut self, py: Python<'_>) -> PyResult<bool> {
        let Some(State::Idle(handle)) = self.state.get_mut().expect("exclusive access") else {
            return Err(StoreError::new_err("transaction already active"));
        };
        let runtime = &self.runtime;
        py.detach(|| {
            runtime.block_on(async {
                match handle.as_mut() {
                    Handle::Tree(tree) => tree.retry_commit().await,
                    Handle::Sql(db) => db.retry_commit().await,
                }
            })
        })
        .map_err(store_error)
    }

    fn get<'py>(&mut self, py: Python<'py>, key: &[u8]) -> PyResult<Option<Bound<'py, PyBytes>>> {
        Ok(self
            .with_tree(|tx| tx.get(key))?
            .map(|value| PyBytes::new(py, &value)))
    }

    fn insert(&mut self, key: &[u8], value: &[u8]) -> PyResult<()> {
        self.with_tree(|tx| tx.insert(key, value))
    }

    fn remove(&mut self, key: &[u8]) -> PyResult<bool> {
        self.with_tree(|tx| tx.remove(key))
    }

    #[pyo3(signature = (start, end, limit))]
    fn scan<'py>(
        &mut self,
        py: Python<'py>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: u32,
    ) -> PyResult<Vec<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)>> {
        Ok(self
            .with_tree(|tx| tx.scan(start, end, limit))?
            .into_iter()
            .map(|Entry { key, value }| (PyBytes::new(py, &key), PyBytes::new(py, &value)))
            .collect())
    }

    fn run(
        &mut self,
        py: Python<'_>,
        sql: &str,
        parameters: Vec<Bound<'_, PyAny>>,
    ) -> PyResult<SqlOutput> {
        let parameters = parameters
            .into_iter()
            .map(sql_value)
            .collect::<PyResult<Vec<_>>>()?;
        if matches!(
            self.state.get_mut().expect("exclusive access"),
            Some(State::Idle(_))
        ) {
            self.begin(py)?;
        }
        let result = py.detach(|| {
            self.with_transaction(|tx| match tx {
                Transaction::Sql(tx) => tx
                    .run(sql, database::params_from_iter(parameters))
                    .map_err(store_error),
                Transaction::Tree(_) => Err(StoreError::new_err("expected a SQL transaction")),
            })
        })?;
        sql_output(py, result)
    }
}

fn sql_value(value: Bound<'_, PyAny>) -> PyResult<Value> {
    if value.is_none() {
        Ok(Value::Null)
    } else if let Ok(value) = value.cast::<PyInt>() {
        Ok(Value::Integer(value.extract()?))
    } else if let Ok(value) = value.cast::<PyFloat>() {
        Ok(Value::Real(value.extract()?))
    } else if let Ok(value) = value.cast::<PyString>() {
        Ok(Value::Text(value.extract()?))
    } else if let Ok(value) = value.cast::<PyBytes>() {
        Ok(Value::Blob(value.as_bytes().to_vec()))
    } else {
        Err(PyTypeError::new_err(
            "SQL parameters must be None, int, float, str, or bytes",
        ))
    }
}

fn sql_output(py: Python<'_>, result: StatementResult) -> PyResult<SqlOutput> {
    let rows = result
        .rows
        .map(|result| {
            let rows = result
                .rows
                .into_iter()
                .map(|row| {
                    let values = row.into_iter().map(|value| match value {
                        Value::Null => Ok(py.None().into_bound(py)),
                        Value::Integer(value) => value.into_bound_py_any(py),
                        Value::Real(value) => value.into_bound_py_any(py),
                        Value::Text(value) => value.into_bound_py_any(py),
                        Value::Blob(value) => Ok(PyBytes::new(py, &value).into_any()),
                    });
                    Ok(PyTuple::new(py, values.collect::<PyResult<Vec<_>>>()?)?.unbind())
                })
                .collect::<PyResult<_>>()?;
            Ok::<_, PyErr>((result.columns, rows))
        })
        .transpose()?;
    Ok((rows, result.changed, result.last_insert_rowid))
}

#[pymodule(gil_used = true)]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    module.add_class::<Client>()?;
    module.add("sqlite_version", database::sqlite_version())?;
    module.add("StoreError", py.get_type::<StoreError>())?;
    module.add("ConflictError", py.get_type::<ConflictError>())?;
    module.add("CommitUnknownError", py.get_type::<CommitUnknownError>())?;
    module.add("PendingCommitError", py.get_type::<PendingCommitError>())?;
    module.add("IntegrityError", py.get_type::<IntegrityError>())?;
    Ok(())
}
