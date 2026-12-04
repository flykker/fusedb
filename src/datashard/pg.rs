//! PostgreSQL v3 simple-query frontend for the local row-table service.

mod sql;

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use super::{Column, Error, MAX_PAGE, Mutation, Reply, Request, Row, Table, Type, Value, call};
use crate::blobstorage::local::private_root;
use crate::kv::{self, local::bind_locked};
use sql::{Filter, Operator, Statement};

const MAX_MESSAGE: usize = 4 * 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(60);
const PROTOCOL_V3: u32 = 196_608;
const SSL_REQUEST: u32 = 80_877_103;
const GSS_REQUEST: u32 = 80_877_104;
const CANCEL_REQUEST: u32 = 80_877_102;

/// Listen for `psql -h ROOT -p PORT` on a Unix socket in the private cluster root.
pub fn serve(root: impl AsRef<Path>, port: u16) -> io::Result<()> {
    let root = private_root(root.as_ref())?;
    let path = root.join(format!(".s.PGSQL.{port}"));
    let (_lock, listener) = bind_locked(&path)?;
    listener.set_nonblocking(false)?;
    for connection in listener.incoming() {
        match connection {
            Ok(mut connection) => {
                let root = root.clone();
                std::thread::Builder::new().spawn(move || {
                    let _ = session(&root, &mut connection);
                })?;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn session(root: &Path, connection: &mut UnixStream) -> io::Result<()> {
    connection.set_read_timeout(Some(IO_TIMEOUT))?;
    connection.set_write_timeout(Some(IO_TIMEOUT))?;
    loop {
        let startup = read_body(connection)?;
        let Some(code) = startup.first_chunk::<4>().copied().map(u32::from_be_bytes) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "short startup packet",
            ));
        };
        match code {
            SSL_REQUEST | GSS_REQUEST if startup.len() == 4 => connection.write_all(b"N")?,
            CANCEL_REQUEST => return Ok(()),
            PROTOCOL_V3 if startup[4..].ends_with(&[0]) => break,
            _ => {
                return send_error(
                    connection,
                    &QueryError::new("0A000", "expected PostgreSQL protocol 3.0"),
                );
            }
        }
    }
    message(connection, b'R', &0u32.to_be_bytes())?;
    for (key, value) in [
        ("server_version", "15.0"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("standard_conforming_strings", "on"),
    ] {
        let mut body = Vec::new();
        cstring(&mut body, key);
        cstring(&mut body, value);
        message(connection, b'S', &body)?;
    }
    ready(connection)?;

    loop {
        let mut tag = [0];
        if connection.read(&mut tag)? == 0 {
            return Ok(());
        }
        let body = read_body(connection)?;
        match tag[0] {
            b'X' => return Ok(()),
            b'Q' => {
                let result = body
                    .strip_suffix(&[0])
                    .filter(|body| !body.contains(&0))
                    .and_then(|body| std::str::from_utf8(body).ok())
                    .ok_or_else(|| QueryError::new("22021", "expected a UTF-8 query"))
                    .and_then(sql::parse)
                    .and_then(|statement| {
                        statement
                            .map(|statement| execute(root, statement))
                            .transpose()
                    });
                match result {
                    Ok(Some(output)) => send_output(connection, output)?,
                    Ok(None) => message(connection, b'I', &[])?,
                    Err(error) => send_error(connection, &error)?,
                }
                ready(connection)?;
            }
            _ => {
                send_error(
                    connection,
                    &QueryError::new("0A000", "only the simple-query protocol is supported"),
                )?;
                return Ok(());
            }
        }
    }
}

fn read_body(connection: &mut UnixStream) -> io::Result<Vec<u8>> {
    let mut len = [0; 4];
    connection.read_exact(&mut len)?;
    let len = u32::from_be_bytes(len) as usize;
    if !(4..=MAX_MESSAGE).contains(&len) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid PostgreSQL message length",
        ));
    }
    let mut body = vec![0; len - 4];
    connection.read_exact(&mut body)?;
    Ok(body)
}

fn cstring(body: &mut Vec<u8>, text: &str) {
    body.extend_from_slice(text.as_bytes());
    body.push(0);
}

fn message(connection: &mut UnixStream, tag: u8, body: &[u8]) -> io::Result<()> {
    let mut header = [tag; 5];
    header[1..].copy_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    connection.write_all(&header)?;
    connection.write_all(body)
}

fn ready(connection: &mut UnixStream) -> io::Result<()> {
    message(connection, b'Z', b"I")
}

struct QueryError {
    code: &'static str,
    detail: String,
}

impl QueryError {
    fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }

    fn syntax(detail: impl Into<String>) -> Self {
        Self::new("42601", detail)
    }

    fn value() -> Self {
        Self::new("22023", "invalid value or row shape")
    }

    fn storage(error: Error) -> Self {
        match error {
            Error::TableExists => Self::new("42P07", "table already exists"),
            Error::TableNotFound => Self::new("42P01", "table does not exist"),
            Error::DuplicateKey => Self::new("23505", "duplicate primary key"),
            Error::CrossShardTransaction => {
                Self::new("0A000", "statement writes to multiple shards")
            }
            Error::InvalidInput => Self::value(),
            Error::SplitInProgress => Self::new("40001", "shard split is in progress, retry later"),
            Error::Storage(kv::Error::OutcomeUnknown) => {
                Self::new("40003", "write outcome unknown")
            }
            Error::Storage(kv::Error::Unavailable | kv::Error::StaleEpoch { .. }) => {
                Self::new("57P03", "tablet is unavailable")
            }
            Error::Storage(kv::Error::Overloaded) => {
                Self::new("53300", "tablet is overloaded, retry later")
            }
            error => Self::new("XX000", format!("row-table service error: {error:?}")),
        }
    }
}

fn send_error(connection: &mut UnixStream, error: &QueryError) -> io::Result<()> {
    let mut body = vec![b'S'];
    cstring(&mut body, "ERROR");
    body.push(b'C');
    cstring(&mut body, error.code);
    body.push(b'M');
    cstring(&mut body, &error.detail);
    body.push(0);
    message(connection, b'E', &body)
}

enum Output {
    Command(String),
    Rows {
        columns: Vec<Column>,
        rows: Vec<Row>,
    },
}

fn send_output(connection: &mut UnixStream, output: Output) -> io::Result<()> {
    let command = match output {
        Output::Command(command) => command,
        Output::Rows { columns, rows } => {
            let mut body = (columns.len() as u16).to_be_bytes().to_vec();
            for column in &columns {
                cstring(&mut body, &column.definition.name);
                body.extend_from_slice(&0u32.to_be_bytes()); // No PostgreSQL relation OID.
                body.extend_from_slice(&0u16.to_be_bytes());
                let (oid, size): (u32, i16) = match column.definition.ty {
                    Type::Uint64 => (1700, -1), // NUMERIC holds the full unsigned range.
                    Type::Int64 => (20, 8),
                    Type::Text => (25, -1),
                    Type::Bool => (16, 1),
                };
                body.extend_from_slice(&oid.to_be_bytes());
                body.extend_from_slice(&size.to_be_bytes());
                body.extend_from_slice(&(-1i32).to_be_bytes());
                body.extend_from_slice(&0u16.to_be_bytes()); // Text format.
            }
            message(connection, b'T', &body)?;
            for row in &rows {
                body.clear();
                body.extend_from_slice(&(row.len() as u16).to_be_bytes());
                for value in row {
                    match value {
                        Value::Null => body.extend_from_slice(&(-1i32).to_be_bytes()),
                        Value::Uint64(value) => field(&mut body, &value.to_string()),
                        Value::Int64(value) => field(&mut body, &value.to_string()),
                        Value::Text(value) => field(&mut body, value),
                        Value::Bool(value) => field(&mut body, if *value { "t" } else { "f" }),
                    }
                }
                message(connection, b'D', &body)?;
            }
            format!("SELECT {}", rows.len())
        }
    };
    let mut body = Vec::new();
    cstring(&mut body, &command);
    message(connection, b'C', &body)
}

fn field(body: &mut Vec<u8>, text: &str) {
    body.extend_from_slice(&(text.len() as u32).to_be_bytes());
    body.extend_from_slice(text.as_bytes());
}

fn request(root: &Path, request: Request) -> Result<Reply, QueryError> {
    call(root, &request)
        .map_err(|_| match request {
            Request::Create { .. } | Request::Transact { .. } => {
                QueryError::new("40003", "write outcome unknown")
            }
            _ => QueryError::new("57P03", "row-table service is unavailable"),
        })?
        .map_err(QueryError::storage)
}

fn describe(root: &Path, table: &str) -> Result<Table, QueryError> {
    match request(
        root,
        Request::Describe {
            table: table.into(),
        },
    )? {
        Reply::Table(table) => Ok(table),
        _ => Err(QueryError::new("XX000", "unexpected catalog reply")),
    }
}

fn request_id() -> Result<u64, QueryError> {
    let mut random = File::open("/dev/urandom")
        .map_err(|_| QueryError::new("XX000", "cannot allocate request ID"))?;
    loop {
        let mut bytes = [0; 8];
        random
            .read_exact(&mut bytes)
            .map_err(|_| QueryError::new("XX000", "cannot allocate request ID"))?;
        let id = u64::from_le_bytes(bytes);
        if id != 0 {
            return Ok(id);
        }
    }
}

fn column_indexes(schema: &Table, names: Option<Vec<String>>) -> Result<Vec<usize>, QueryError> {
    names.map_or_else(
        || Ok((0..schema.columns.len()).collect()),
        |names| {
            names
                .iter()
                .map(|name| {
                    schema
                        .columns
                        .iter()
                        .position(|c| c.definition.name == *name)
                        .ok_or_else(|| {
                            QueryError::new("42703", format!("column {name} does not exist"))
                        })
                })
                .collect()
        },
    )
}

fn execute(root: &Path, statement: Statement) -> Result<Output, QueryError> {
    match statement {
        Statement::Create { table, definition } => {
            match request(
                root,
                Request::Create {
                    request_id: request_id()?,
                    table,
                    definition,
                },
            )? {
                Reply::Table(_) => Ok(Output::Command("CREATE TABLE".into())),
                _ => Err(QueryError::new("XX000", "unexpected create reply")),
            }
        }
        Statement::Insert {
            table,
            columns,
            rows,
            upsert,
        } => {
            let schema = describe(root, &table)?;
            let positions = column_indexes(&schema, columns)?;
            if positions.iter().collect::<BTreeSet<_>>().len() != positions.len() {
                return Err(QueryError::new("42701", "duplicate column"));
            }
            let mut mutations = Vec::with_capacity(rows.len());
            for literals in rows {
                if literals.len() != positions.len() {
                    return Err(QueryError::value());
                }
                let mut row = vec![Value::Null; schema.columns.len()];
                for (literal, &index) in literals.into_iter().zip(&positions) {
                    row[index] = literal.value(schema.columns[index].definition.ty)?;
                }
                mutations.push(if upsert {
                    Mutation::Upsert(row)
                } else {
                    Mutation::Insert(row)
                });
            }
            let changed = mutate(root, table, mutations)?;
            Ok(Output::Command(format!("INSERT 0 {changed}")))
        }
        Statement::Delete { table, filter } => {
            let schema = describe(root, &table)?;
            check_key(&schema, &filter.column)?;
            let changed = mutate(root, table, vec![Mutation::Delete(filter.key)])?;
            Ok(Output::Command(format!("DELETE {changed}")))
        }
        Statement::Select {
            table,
            columns,
            filters,
            order,
            limit,
        } => {
            let schema = describe(root, &table)?;
            let indexes = column_indexes(&schema, columns)?;
            if let Some(order) = order {
                check_key(&schema, &order)?;
            }
            let columns = indexes
                .iter()
                .map(|&index| schema.columns[index].clone())
                .collect();
            let rows = select(root, &schema, table, filters, limit)?;
            let rows = rows
                .into_iter()
                .map(|row| indexes.iter().map(|&i| row[i].clone()).collect())
                .collect();
            Ok(Output::Rows { columns, rows })
        }
    }
}

fn mutate(root: &Path, table: String, mutations: Vec<Mutation>) -> Result<usize, QueryError> {
    match request(
        root,
        Request::Transact {
            request_id: request_id()?,
            table,
            mutations,
        },
    )? {
        Reply::Transaction(result) => Ok(result.changed),
        _ => Err(QueryError::new("XX000", "unexpected transaction reply")),
    }
}

fn check_key(schema: &Table, name: &str) -> Result<(), QueryError> {
    let key = &schema.columns[schema.primary_key as usize - 1]
        .definition
        .name;
    if name == key {
        Ok(())
    } else {
        Err(QueryError::new(
            "0A000",
            "only the primary key is supported here",
        ))
    }
}

fn select(
    root: &Path,
    schema: &Table,
    table: String,
    filters: Vec<Filter>,
    limit: Option<usize>,
) -> Result<Vec<Row>, QueryError> {
    let mut lower = 0;
    let mut upper = u64::MAX;
    let mut empty = false;
    for Filter { column, op, key } in filters {
        check_key(schema, &column)?;
        match op {
            Operator::Eq => {
                lower = lower.max(key);
                upper = upper.min(key);
            }
            Operator::Lt if key == 0 => empty = true,
            Operator::Lt => upper = upper.min(key - 1),
            Operator::Le => upper = upper.min(key),
            Operator::Gt if key == u64::MAX => empty = true,
            Operator::Gt => lower = lower.max(key + 1),
            Operator::Ge => lower = lower.max(key),
        }
    }
    if empty || lower > upper || limit == Some(0) {
        return Ok(Vec::new());
    }
    if lower == upper {
        return match request(root, Request::Get { table, key: lower })? {
            Reply::Row(row) => Ok(row.into_iter().collect()),
            _ => Err(QueryError::new("XX000", "unexpected row reply")),
        };
    }
    let Reply::Range { rows, next } = request(
        root,
        Request::Range {
            table,
            start: lower,
            end: upper.checked_add(1),
            limit: limit.unwrap_or(MAX_PAGE).min(MAX_PAGE),
        },
    )?
    else {
        return Err(QueryError::new("XX000", "unexpected range reply"));
    };
    if next.is_some() && limit != Some(rows.len()) {
        return Err(QueryError::new(
            "54000",
            format!("use LIMIT {MAX_PAGE} or a narrower primary-key range"),
        ));
    }
    Ok(rows)
}
