//! PostgreSQL v3 frontend for the local row-table service.

mod extended;
mod sql;

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::local::Service;
use super::{Column, Error, MAX_PAGE, MAX_ROW, Mutation, Reply, Request, Row, Table, Type, Value};
use crate::kv;
use sql::{Filter, Literal, Operator, Statement};

const MAX_MESSAGE: usize = 4 * 1024 * 1024;
const MAX_SESSIONS: usize = 32;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const IO_TIMEOUT: Duration = Duration::from_secs(60);
const PROTOCOL_V3: u32 = 196_608;
const SSL_REQUEST: u32 = 80_877_103;
const GSS_REQUEST: u32 = 80_877_104;
const CANCEL_REQUEST: u32 = 80_877_102;

pub(crate) fn bind(address: SocketAddr) -> io::Result<TcpListener> {
    if !address.ip().is_loopback() {
        return Err(crate::invalid_input(
            "PostgreSQL TCP requires a loopback address",
        ));
    }
    let listener = TcpListener::bind(address)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

fn timeouts(connection: &TcpStream, timeout: Duration) -> io::Result<()> {
    connection.set_read_timeout(Some(timeout))?;
    connection.set_write_timeout(Some(timeout))
}

#[derive(Default)]
pub(super) struct Sessions(Vec<(TcpStream, JoinHandle<()>)>);

impl Sessions {
    pub fn start(&mut self, service: Arc<Service>, mut connection: TcpStream) -> io::Result<()> {
        self.0.retain(|(_, task)| !task.is_finished());
        if self.0.len() < MAX_SESSIONS {
            connection.set_nonblocking(false)?;
            connection.set_nodelay(true)?;
            let socket = connection.try_clone()?;
            let task = thread::Builder::new()
                .name("postgres-session".into())
                .spawn(move || {
                    let _ = session(&service, &mut connection);
                    let _ = connection.shutdown(Shutdown::Both);
                })?;
            self.0.push((socket, task));
        }
        Ok(())
    }
}

impl Drop for Sessions {
    fn drop(&mut self) {
        for (socket, _) in &self.0 {
            let _ = socket.shutdown(Shutdown::Both);
        }
        for (_, task) in self.0.drain(..) {
            let _ = task.join();
        }
    }
}

fn session(service: &Service, connection: &mut TcpStream) -> io::Result<()> {
    let startup_deadline = Instant::now() + STARTUP_TIMEOUT;
    loop {
        let startup = read_startup(connection, startup_deadline)?;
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
    timeouts(connection, IO_TIMEOUT)?;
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

    let mut extended = extended::Session::default();
    let mut wait_for_sync = false;
    loop {
        let mut tag = [0];
        if connection.read(&mut tag)? == 0 {
            return Ok(());
        }
        let body = read_body(connection)?;
        if tag[0] == b'X' {
            return Ok(());
        }
        if wait_for_sync && tag[0] != b'S' {
            continue;
        }
        match tag[0] {
            b'Q' => {
                extended.clear_unnamed();
                let result = body
                    .strip_suffix(&[0])
                    .filter(|body| !body.contains(&0))
                    .and_then(|body| std::str::from_utf8(body).ok())
                    .ok_or_else(|| QueryError::new("22021", "expected a UTF-8 query"))
                    .and_then(sql::parse)
                    .and_then(|statement| {
                        statement
                            .map(|statement| execute(service, statement, &[]))
                            .transpose()
                    });
                match result {
                    Ok(Some(output)) => send_output(connection, output)?,
                    Ok(None) => message(connection, b'I', &[])?,
                    Err(error) => send_error(connection, &error)?,
                }
                ready(connection)?;
            }
            b'S' if body.is_empty() => {
                wait_for_sync = false;
                extended.sync();
                ready(connection)?;
            }
            _ => match extended.handle(service, connection, tag[0], &body) {
                Ok(()) => (),
                Err(extended::Error::Query(error)) => {
                    send_error(connection, &error)?;
                    wait_for_sync = true;
                }
                Err(extended::Error::Io(error)) => return Err(error),
            },
        }
    }
}

fn read_startup(connection: &mut TcpStream, deadline: Instant) -> io::Result<Vec<u8>> {
    struct Startup<'a>(&'a mut TcpStream, Instant);
    impl Read for Startup<'_> {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            let remaining = self.1.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "startup deadline"));
            }
            timeouts(self.0, remaining)?;
            self.0.read(bytes)
        }
    }
    read_body(&mut Startup(connection, deadline))
}

fn read_body(connection: &mut impl Read) -> io::Result<Vec<u8>> {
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

fn message(connection: &mut impl Write, tag: u8, body: &[u8]) -> io::Result<()> {
    let mut header = [tag; 5];
    header[1..].copy_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    connection.write_all(&header)?;
    connection.write_all(body)
}

fn ready(connection: &mut impl Write) -> io::Result<()> {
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

fn send_error(connection: &mut impl Write, error: &QueryError) -> io::Result<()> {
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

fn send_output(connection: &mut impl Write, output: Output) -> io::Result<()> {
    let command = match output {
        Output::Command(command) => command,
        Output::Rows { columns, rows } => {
            extended::row_description(connection, &columns, &[])?;
            extended::send_rows(connection, &rows, &[])?;
            format!("SELECT {}", rows.len())
        }
    };
    complete(connection, &command)
}

fn complete(connection: &mut impl Write, command: &str) -> io::Result<()> {
    let mut body = Vec::new();
    cstring(&mut body, command);
    message(connection, b'C', &body)
}

fn request(service: &Service, request: Request) -> Result<Reply, QueryError> {
    service.handle(request).map_err(QueryError::storage)
}

fn describe(service: &Service, table: &str) -> Result<Table, QueryError> {
    match request(
        service,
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

fn execute(
    service: &Service,
    statement: Statement,
    params: &[Literal],
) -> Result<Output, QueryError> {
    match statement {
        Statement::Create { table, definition } => {
            match request(
                service,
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
            let schema = describe(service, &table)?;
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
                let mut text_bytes = 0;
                for (literal, &index) in literals.into_iter().zip(&positions) {
                    let value = literal.value(schema.columns[index].definition.ty, params)?;
                    if let Value::Text(text) = &value {
                        text_bytes += text.len();
                        if text_bytes > MAX_ROW {
                            return Err(QueryError::value());
                        }
                    }
                    row[index] = value;
                }
                mutations.push(if upsert {
                    Mutation::Upsert(row)
                } else {
                    Mutation::Insert(row)
                });
            }
            let changed = mutate(service, table, mutations)?;
            Ok(Output::Command(format!("INSERT 0 {changed}")))
        }
        Statement::Delete { table, filter } => {
            let schema = describe(service, &table)?;
            check_key(&schema, &filter.column)?;
            let changed = mutate(
                service,
                table,
                vec![Mutation::Delete(filter.key.key(params)?)],
            )?;
            Ok(Output::Command(format!("DELETE {changed}")))
        }
        Statement::Select {
            table,
            columns,
            filters,
            order,
            limit,
        } => {
            let schema = describe(service, &table)?;
            let indexes = column_indexes(&schema, columns)?;
            if let Some(order) = order {
                check_key(&schema, &order)?;
            }
            let columns = indexes
                .iter()
                .map(|&index| schema.columns[index].clone())
                .collect();
            let rows = select(service, &schema, table, filters, limit, params)?;
            let text_bytes: usize = rows
                .iter()
                .flat_map(|row| indexes.iter().map(|&i| &row[i]))
                .filter_map(|value| {
                    if let Value::Text(text) = value {
                        Some(text.len())
                    } else {
                        None
                    }
                })
                .sum();
            if text_bytes > MAX_PAGE * MAX_ROW {
                return Err(QueryError::new(
                    "54000",
                    "projected result is too large, use a narrower projection or LIMIT",
                ));
            }
            let rows = rows
                .into_iter()
                .map(|row| indexes.iter().map(|&i| row[i].clone()).collect())
                .collect();
            Ok(Output::Rows { columns, rows })
        }
    }
}

fn mutate(service: &Service, table: String, mutations: Vec<Mutation>) -> Result<usize, QueryError> {
    match request(
        service,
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
    service: &Service,
    schema: &Table,
    table: String,
    filters: Vec<Filter>,
    limit: Option<usize>,
    params: &[Literal],
) -> Result<Vec<Row>, QueryError> {
    let mut lower = 0;
    let mut upper = u64::MAX;
    let mut empty = false;
    for Filter { column, op, key } in filters {
        check_key(schema, &column)?;
        let key = key.key(params)?;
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
        return match request(service, Request::Get { table, key: lower })? {
            Reply::Row(row) => Ok(row.into_iter().collect()),
            _ => Err(QueryError::new("XX000", "unexpected row reply")),
        };
    }
    let Reply::Range { rows, next } = request(
        service,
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
