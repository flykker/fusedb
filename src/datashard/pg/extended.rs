use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::Arc;

use super::sql::{Literal, Statement};
use super::{
    Column, Output, QueryError, Row, Service, Type, Value, check_key, column_indexes, complete,
    cstring, describe, execute, message,
};

const MAX_OBJECTS: usize = 32;
const BOOL: u32 = 16;
const INT8: u32 = 20;
const INT2: u32 = 21;
const INT4: u32 = 23;
const TEXT: u32 = 25;
const VARCHAR: u32 = 1043;
const NUMERIC: u32 = 1700;

#[derive(Default)]
pub(super) struct Session {
    statements: HashMap<String, Arc<Prepared>>,
    portals: HashMap<String, Portal>,
}

struct Prepared {
    statement: Option<Statement>,
    parameters: Vec<u32>,
    columns: Vec<Column>,
}

struct Portal {
    prepared: Arc<Prepared>,
    parameters: Vec<Literal>,
    formats: Vec<bool>,
    state: PortalState,
}

enum PortalState {
    New,
    Rows { rows: Vec<Row>, sent: usize },
    Done,
}

pub(super) enum Error {
    Query(QueryError),
    Io(io::Error),
}

impl From<QueryError> for Error {
    fn from(error: QueryError) -> Self {
        Self::Query(error)
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl Session {
    pub(super) fn clear_unnamed(&mut self) {
        self.statements.remove("");
        self.sync();
    }

    pub(super) fn sync(&mut self) {
        self.portals.clear();
    }

    pub(super) fn handle(
        &mut self,
        service: &Service,
        io: &mut impl Write,
        tag: u8,
        bytes: &[u8],
    ) -> Result<(), Error> {
        let mut input = Input(bytes);
        match tag {
            b'P' => {
                let name = input.name()?;
                let query = input.string()?;
                let count = input.count()?;
                let types = (0..count).map(|_| input.u32()).collect::<Result<_, _>>()?;
                input.end()?;
                if name.is_empty() {
                    self.statements.remove("");
                }
                check_slot(&self.statements, name, "42P05")?;
                let prepared = prepare(service, super::sql::parse(query)?, types)?;
                self.statements.insert(name.into(), Arc::new(prepared));
                message(io, b'1', &[])?;
            }
            b'B' => {
                let portal = input.name()?;
                let name = input.name()?;
                if portal.is_empty() {
                    self.portals.remove("");
                }
                check_slot(&self.portals, portal, "42P03")?;
                let prepared = self.statements.get(name).ok_or_else(no_statement)?;
                let formats = input.formats(prepared.parameters.len())?;
                if input.count()? != prepared.parameters.len() {
                    return Err(protocol().into());
                }
                let parameters = prepared
                    .parameters
                    .iter()
                    .zip(formats)
                    .map(|(&oid, binary)| match input.i32()? {
                        -1 => Ok(Literal::Null),
                        size if size >= 0 => decode(oid, binary, input.take(size as usize)?),
                        _ => Err(protocol()),
                    })
                    .collect::<Result<_, _>>()?;
                let formats = input.formats(prepared.columns.len())?;
                input.end()?;
                self.portals.insert(
                    portal.into(),
                    Portal {
                        prepared: prepared.clone(),
                        parameters,
                        formats,
                        state: PortalState::New,
                    },
                );
                message(io, b'2', &[])?;
            }
            b'D' => {
                let kind = input.byte()?;
                let name = input.name()?;
                input.end()?;
                let (columns, formats) = match kind {
                    b'S' => {
                        let prepared = self.statements.get(name).ok_or_else(no_statement)?;
                        let mut body = (prepared.parameters.len() as u16).to_be_bytes().to_vec();
                        for oid in &prepared.parameters {
                            body.extend_from_slice(&oid.to_be_bytes());
                        }
                        message(io, b't', &body)?;
                        (&prepared.columns, &[][..])
                    }
                    b'P' => {
                        let portal = self.portals.get(name).ok_or_else(no_portal)?;
                        (&portal.prepared.columns, portal.formats.as_slice())
                    }
                    _ => return Err(protocol().into()),
                };
                if columns.is_empty() {
                    message(io, b'n', &[])?;
                } else {
                    row_description(io, columns, formats)?;
                }
            }
            b'E' => {
                let name = input.name()?;
                let limit = usize::try_from(input.i32()?).map_err(|_| protocol())?;
                input.end()?;
                let portal = self.portals.get_mut(name).ok_or_else(no_portal)?;
                portal.run(service, io, limit)?;
            }
            b'C' => {
                let kind = input.byte()?;
                let name = input.name()?;
                input.end()?;
                match kind {
                    b'S' => {
                        self.statements.remove(name);
                    }
                    b'P' => {
                        self.portals.remove(name);
                    }
                    _ => return Err(protocol().into()),
                }
                message(io, b'3', &[])?;
            }
            b'H' => {
                input.end()?;
                io.flush()?;
            }
            _ => return Err(protocol().into()),
        }
        Ok(())
    }
}

impl Portal {
    fn run(&mut self, service: &Service, io: &mut impl Write, limit: usize) -> Result<(), Error> {
        if matches!(self.state, PortalState::New) {
            self.state = PortalState::Done;
            let Some(statement) = self.prepared.statement.clone() else {
                return Ok(message(io, b'I', &[])?);
            };
            match execute(service, statement, &self.parameters)? {
                Output::Command(command) => return Ok(complete(io, &command)?),
                Output::Rows { rows, .. } => self.state = PortalState::Rows { rows, sent: 0 },
            }
        }
        if let PortalState::Rows { rows, sent } = &mut self.state {
            let end = if limit == 0 {
                rows.len()
            } else {
                (*sent + limit).min(rows.len())
            };
            send_rows(io, &rows[*sent..end], &self.formats)?;
            if end < rows.len() {
                *sent = end;
                return Ok(message(io, b's', &[])?);
            }
            self.state = PortalState::Done;
            return Ok(complete(io, &format!("SELECT {end}"))?);
        }
        Err(QueryError::new("55000", "portal already completed").into())
    }
}

fn prepare(
    service: &Service,
    statement: Option<Statement>,
    mut types: Vec<u32>,
) -> Result<Prepared, QueryError> {
    let mut used = Vec::new();
    let mut parameter = |literal: &Literal, ty: Type| {
        if let Literal::Parameter(index) = *literal {
            used.resize(used.len().max(index + 1), None);
            let inferred = used[index].get_or_insert(ty);
            if *inferred != ty
                && !matches!(
                    (*inferred, ty),
                    (Type::Uint64, Type::Int64) | (Type::Int64, Type::Uint64)
                )
            {
                return Err(QueryError::new("42P08", "inconsistent parameter types"));
            }
        }
        Ok(())
    };
    let columns = match &statement {
        Some(Statement::Insert {
            table,
            columns,
            rows,
            ..
        }) => {
            let table = describe(service, table)?;
            let indexes = column_indexes(&table, columns.clone())?;
            for row in rows {
                if row.len() != indexes.len() {
                    return Err(QueryError::value());
                }
                for (literal, &index) in row.iter().zip(&indexes) {
                    parameter(literal, table.columns[index].definition.ty)?;
                }
            }
            Vec::new()
        }
        Some(Statement::Delete { table, filter }) => {
            let table = describe(service, table)?;
            check_key(&table, &filter.column)?;
            parameter(&filter.key, Type::Uint64)?;
            Vec::new()
        }
        Some(Statement::Select {
            table,
            columns,
            filters,
            order,
            ..
        }) => {
            let table = describe(service, table)?;
            for filter in filters {
                check_key(&table, &filter.column)?;
                parameter(&filter.key, Type::Uint64)?;
            }
            if let Some(order) = order {
                check_key(&table, order)?;
            }
            column_indexes(&table, columns.clone())?
                .into_iter()
                .map(|i| table.columns[i].clone())
                .collect()
        }
        _ => Vec::new(),
    };
    types.resize(types.len().max(used.len()), 0);
    for (index, oid) in types.iter_mut().enumerate() {
        let inferred = used.get(index).copied().flatten();
        if *oid == 0 {
            *oid = inferred
                .map(|ty| wire_type(ty).0)
                .ok_or_else(|| QueryError::new("42P18", "parameter type is unknown"))?;
        }
        let compatible = matches!(
            (inferred, *oid),
            (
                None | Some(Type::Uint64 | Type::Int64),
                INT2 | INT4 | INT8 | NUMERIC
            ) | (None | Some(Type::Text), TEXT | VARCHAR)
                | (None | Some(Type::Bool), BOOL)
        );
        if !compatible {
            return Err(QueryError::new(
                "42804",
                "unsupported parameter type for column",
            ));
        }
    }
    Ok(Prepared {
        statement,
        parameters: types,
        columns,
    })
}

fn protocol() -> QueryError {
    QueryError::new("08P01", "invalid extended-query message")
}
fn no_statement() -> QueryError {
    QueryError::new("26000", "prepared statement does not exist")
}
fn no_portal() -> QueryError {
    QueryError::new("34000", "portal does not exist")
}

fn check_slot<T>(
    map: &HashMap<String, T>,
    name: &str,
    duplicate: &'static str,
) -> Result<(), QueryError> {
    if map.contains_key(name) {
        return Err(QueryError::new(duplicate, "name already exists"));
    }
    if map.len() >= MAX_OBJECTS {
        return Err(QueryError::new(
            "54000",
            "too many prepared statements or portals",
        ));
    }
    Ok(())
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, size: usize) -> Result<&'a [u8], QueryError> {
        let (head, tail) = self.0.split_at_checked(size).ok_or_else(protocol)?;
        self.0 = tail;
        Ok(head)
    }
    fn byte(&mut self) -> Result<u8, QueryError> {
        Ok(self.take(1)?[0])
    }
    fn count(&mut self) -> Result<usize, QueryError> {
        let count = u16::from_be_bytes(self.take(2)?.try_into().unwrap()) as usize;
        if count > 1024 {
            return Err(protocol());
        }
        Ok(count)
    }
    fn i32(&mut self) -> Result<i32, QueryError> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> Result<u32, QueryError> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn string(&mut self) -> Result<&'a str, QueryError> {
        let len = self
            .0
            .iter()
            .position(|&byte| byte == 0)
            .ok_or_else(protocol)?;
        std::str::from_utf8(&self.take(len + 1)?[..len]).map_err(|_| protocol())
    }
    fn name(&mut self) -> Result<&'a str, QueryError> {
        let name = self.string()?;
        if name.len() > 256 {
            return Err(protocol());
        }
        Ok(name)
    }
    fn end(&self) -> Result<(), QueryError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(protocol())
        }
    }
    fn formats(&mut self, fields: usize) -> Result<Vec<bool>, QueryError> {
        let count = self.count()?;
        let mut formats = (0..count)
            .map(|_| match self.take(2)? {
                [0, 0] => Ok(false),
                [0, 1] => Ok(true),
                _ => Err(protocol()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        match count {
            0 => formats.resize(fields, false),
            1 => formats.resize(fields, formats[0]),
            _ if count == fields => (),
            _ => return Err(protocol()),
        }
        Ok(formats)
    }
}

fn decode(oid: u32, binary: bool, bytes: &[u8]) -> Result<Literal, QueryError> {
    let invalid = QueryError::value;
    let text = || {
        let value = std::str::from_utf8(bytes).map_err(|_| invalid())?;
        if value.contains('\0') {
            return Err(invalid());
        }
        Ok(value)
    };
    match (oid, binary) {
        (TEXT | VARCHAR, _) => Ok(Literal::Text(text()?.into())),
        (BOOL, true) => match bytes {
            [0] => Ok(Literal::Bool(false)),
            [1] => Ok(Literal::Bool(true)),
            _ => Err(invalid()),
        },
        (BOOL, false) => match text()?.to_ascii_lowercase().as_str() {
            "t" | "true" | "1" => Ok(Literal::Bool(true)),
            "f" | "false" | "0" => Ok(Literal::Bool(false)),
            _ => Err(invalid()),
        },
        (INT2, true) => Ok(Literal::Number(
            i16::from_be_bytes(bytes.try_into().map_err(|_| invalid())?).to_string(),
        )),
        (INT4, true) => Ok(Literal::Number(
            i32::from_be_bytes(bytes.try_into().map_err(|_| invalid())?).to_string(),
        )),
        (INT8, true) => Ok(Literal::Number(
            i64::from_be_bytes(bytes.try_into().map_err(|_| invalid())?).to_string(),
        )),
        (NUMERIC, true) => Ok(Literal::Number(integral_numeric(bytes)?.to_string())),
        (INT2, false) => Ok(Literal::Number(
            text()?.parse::<i16>().map_err(|_| invalid())?.to_string(),
        )),
        (INT4, false) => Ok(Literal::Number(
            text()?.parse::<i32>().map_err(|_| invalid())?.to_string(),
        )),
        (INT8, false) => Ok(Literal::Number(
            text()?.parse::<i64>().map_err(|_| invalid())?.to_string(),
        )),
        (NUMERIC, false) => {
            let value = text()?;
            let integral = match value.split_once('.') {
                Some((whole, fraction)) if fraction.bytes().all(|digit| digit == b'0') => whole,
                Some(_) => return Err(invalid()),
                None => value,
            };
            Ok(Literal::Number(
                integral.parse::<i128>().map_err(|_| invalid())?.to_string(),
            ))
        }
        _ => Err(invalid()),
    }
}

fn integral_numeric(bytes: &[u8]) -> Result<i128, QueryError> {
    let (words, remainder) = bytes.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(QueryError::value());
    }
    let mut words = words.iter().copied();
    let mut word = || {
        words
            .next()
            .map(u16::from_be_bytes)
            .ok_or_else(QueryError::value)
    };
    let count = word()? as usize;
    let weight = word()? as i16;
    let sign = word()?;
    let _scale = word()?;
    if bytes.len() != 8 + count * 2 || !matches!(sign, 0 | 0x4000) {
        return Err(QueryError::value());
    }
    let mut result = 0i128;
    for i in 0..count {
        let digit = word()?;
        if digit == 0 {
            continue;
        }
        let exponent = i32::from(weight) - i as i32;
        if digit >= 10000 || !(0..=9).contains(&exponent) {
            return Err(QueryError::value());
        }
        result = 10000i128
            .pow(exponent as u32)
            .checked_mul(i128::from(digit))
            .and_then(|digit| result.checked_add(digit))
            .ok_or_else(QueryError::value)?;
    }
    Ok(if sign == 0 { result } else { -result })
}

fn wire_type(ty: Type) -> (u32, i16) {
    match ty {
        Type::Uint64 => (NUMERIC, -1),
        Type::Int64 => (INT8, 8),
        Type::Text => (TEXT, -1),
        Type::Bool => (BOOL, 1),
    }
}

pub(super) fn row_description(
    io: &mut impl Write,
    columns: &[Column],
    formats: &[bool],
) -> io::Result<()> {
    let mut body = (columns.len() as u16).to_be_bytes().to_vec();
    for (i, column) in columns.iter().enumerate() {
        cstring(&mut body, &column.definition.name);
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&0u16.to_be_bytes());
        let (oid, size) = wire_type(column.definition.ty);
        body.extend_from_slice(&oid.to_be_bytes());
        body.extend_from_slice(&size.to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes());
        body.extend_from_slice(&u16::from(formats.get(i) == Some(&true)).to_be_bytes());
    }
    message(io, b'T', &body)
}

fn field(body: &mut Vec<u8>, bytes: &[u8]) {
    body.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    body.extend_from_slice(bytes);
}

pub(super) fn send_rows(io: &mut impl Write, rows: &[Row], formats: &[bool]) -> io::Result<()> {
    let mut body = Vec::new();
    for row in rows {
        body.clear();
        body.extend_from_slice(&(row.len() as u16).to_be_bytes());
        for (i, value) in row.iter().enumerate() {
            let binary = formats.get(i) == Some(&true);
            match (value, binary) {
                (Value::Null, _) => body.extend_from_slice(&(-1i32).to_be_bytes()),
                (Value::Uint64(value), true) => numeric_field(&mut body, *value),
                (Value::Uint64(value), false) => field(&mut body, value.to_string().as_bytes()),
                (Value::Int64(value), true) => field(&mut body, &value.to_be_bytes()),
                (Value::Int64(value), false) => field(&mut body, value.to_string().as_bytes()),
                (Value::Text(value), _) => field(&mut body, value.as_bytes()),
                (Value::Bool(value), true) => field(&mut body, &[u8::from(*value)]),
                (Value::Bool(value), false) => field(&mut body, if *value { b"t" } else { b"f" }),
            }
        }
        message(io, b'D', &body)?;
    }
    Ok(())
}

fn numeric_field(body: &mut Vec<u8>, mut value: u64) {
    let mut digits = [0u16; 5];
    let mut count = 0;
    while value != 0 {
        digits[count] = (value % 10000) as u16;
        value /= 10000;
        count += 1;
    }
    body.extend_from_slice(&(8 + 2 * count as u32).to_be_bytes());
    body.extend_from_slice(&(count as u16).to_be_bytes());
    body.extend_from_slice(&(count.saturating_sub(1) as u16).to_be_bytes());
    body.extend_from_slice(&[0; 4]);
    for digit in digits[..count].iter().rev() {
        body.extend_from_slice(&digit.to_be_bytes());
    }
}
