use std::iter::Peekable;
use std::vec::IntoIter;

use super::super::{ColumnDef, TableDef, Type, Value};
use super::QueryError;

pub(super) enum Statement {
    Create {
        table: String,
        definition: TableDef,
    },
    Insert {
        table: String,
        columns: Option<Vec<String>>,
        rows: Vec<Vec<Literal>>,
        upsert: bool,
    },
    Delete {
        table: String,
        filter: Filter,
    },
    Select {
        table: String,
        columns: Option<Vec<String>>,
        filters: Vec<Filter>,
        order: Option<String>,
        limit: Option<usize>,
    },
}

pub(super) struct Filter {
    pub(super) column: String,
    pub(super) op: Operator,
    pub(super) key: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Operator {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
}

pub(super) enum Literal {
    Number(String),
    Text(String),
    Bool(bool),
    Null,
}

impl Literal {
    pub(super) fn value(self, ty: Type) -> Result<Value, QueryError> {
        match (self, ty) {
            (Self::Null, _) => Ok(Value::Null),
            (Self::Text(value), Type::Text) => Ok(Value::Text(value)),
            (Self::Bool(value), Type::Bool) => Ok(Value::Bool(value)),
            (Self::Number(value), Type::Uint64) => value
                .parse()
                .map(Value::Uint64)
                .map_err(|_| QueryError::value()),
            (Self::Number(value), Type::Int64) => value
                .parse()
                .map(Value::Int64)
                .map_err(|_| QueryError::value()),
            _ => Err(QueryError::value()),
        }
    }
}

#[derive(PartialEq)]
enum Token {
    Word(String),
    Name(String),
    Number(String),
    Text(String),
    Symbol(char),
    Operator(Operator),
}

pub(super) fn parse(input: &str) -> Result<Option<Statement>, QueryError> {
    let mut parser = Parser {
        tokens: lex(input)?.into_iter().peekable(),
    };
    if parser.tokens.peek().is_none() || parser.symbol(';') {
        parser.finish()?;
        return Ok(None);
    }
    let statement = if parser.word("create") {
        parser.create()?
    } else if parser.word("insert") {
        parser.insert(false)?
    } else if parser.word("upsert") {
        parser.insert(true)?
    } else if parser.word("delete") {
        parser.delete()?
    } else if parser.word("select") {
        parser.select()?
    } else {
        return Err(QueryError::syntax(
            "expected CREATE TABLE, INSERT, UPSERT, DELETE, or SELECT",
        ));
    };
    parser.finish()?;
    Ok(Some(statement))
}

fn lex(input: &str) -> Result<Vec<Token>, QueryError> {
    let mut chars = input.chars().peekable();
    let mut tokens = Vec::new();
    while let Some(ch) = chars.next() {
        let token = match ch {
            ch if ch.is_ascii_whitespace() => continue,
            '-' if chars.peek() == Some(&'-') => {
                for ch in chars.by_ref() {
                    if ch == '\n' {
                        break;
                    }
                }
                continue;
            }
            '\'' | '"' => {
                let mut value = String::new();
                loop {
                    match chars.next() {
                        Some(next) if next == ch => {
                            if chars.next_if_eq(&ch).is_none() {
                                break;
                            }
                            value.push(ch);
                        }
                        Some(next) => value.push(next),
                        None => return Err(QueryError::syntax("unterminated quoted token")),
                    }
                }
                if ch == '\'' {
                    Token::Text(value)
                } else {
                    Token::Name(value)
                }
            }
            ch if ch.is_ascii_alphabetic() || ch == '_' => {
                let mut word = String::from(ch.to_ascii_lowercase());
                while let Some(next) = chars.next_if(|c| c.is_ascii_alphanumeric() || *c == '_') {
                    word.push(next.to_ascii_lowercase());
                }
                Token::Word(word)
            }
            ch if ch.is_ascii_digit() || matches!(ch, '-' | '+') => {
                let mut number = String::from(ch);
                while let Some(next) = chars.next_if(char::is_ascii_digit) {
                    number.push(next);
                }
                Token::Number(number)
            }
            '=' => Token::Operator(Operator::Eq),
            '<' => Token::Operator(if chars.next_if_eq(&'=').is_some() {
                Operator::Le
            } else {
                Operator::Lt
            }),
            '>' => Token::Operator(if chars.next_if_eq(&'=').is_some() {
                Operator::Ge
            } else {
                Operator::Gt
            }),
            '(' | ')' | ',' | '*' | ';' => Token::Symbol(ch),
            _ => return Err(QueryError::syntax("unsupported SQL token")),
        };
        tokens.push(token);
    }
    Ok(tokens)
}

struct Parser {
    tokens: Peekable<IntoIter<Token>>,
}

impl Parser {
    fn word(&mut self, expected: &str) -> bool {
        self.tokens
            .next_if(|token| matches!(token, Token::Word(word) if word == expected))
            .is_some()
    }

    fn expect_word(&mut self, expected: &str) -> Result<(), QueryError> {
        if self.word(expected) {
            Ok(())
        } else {
            Err(QueryError::syntax(format!("expected {expected}")))
        }
    }

    fn symbol(&mut self, expected: char) -> bool {
        self.tokens.next_if_eq(&Token::Symbol(expected)).is_some()
    }

    fn expect_symbol(&mut self, expected: char) -> Result<(), QueryError> {
        if self.symbol(expected) {
            Ok(())
        } else {
            Err(QueryError::syntax(format!("expected {expected}")))
        }
    }

    fn finish(&mut self) -> Result<(), QueryError> {
        while self.symbol(';') {}
        if self.tokens.next().is_none() {
            Ok(())
        } else {
            Err(QueryError::syntax("expected one SQL statement per request"))
        }
    }

    fn name(&mut self) -> Result<String, QueryError> {
        match self.tokens.next() {
            Some(Token::Word(name) | Token::Name(name)) if super::super::identifier(&name) => {
                Ok(name)
            }
            _ => Err(QueryError::syntax("expected an identifier")),
        }
    }

    fn unsigned<T: std::str::FromStr>(&mut self) -> Result<T, QueryError> {
        match self.tokens.next() {
            Some(Token::Number(n)) => n.parse().map_err(|_| QueryError::value()),
            _ => Err(QueryError::syntax("expected an unsigned integer")),
        }
    }

    fn list<T>(
        &mut self,
        item: impl Fn(&mut Self) -> Result<T, QueryError>,
    ) -> Result<Vec<T>, QueryError> {
        let mut values = vec![item(self)?];
        while self.symbol(',') {
            values.push(item(self)?);
        }
        Ok(values)
    }

    fn parenthesized<T>(
        &mut self,
        item: impl Fn(&mut Self) -> Result<T, QueryError>,
    ) -> Result<Vec<T>, QueryError> {
        self.expect_symbol('(')?;
        let values = self.list(item)?;
        self.expect_symbol(')')?;
        Ok(values)
    }

    fn create(&mut self) -> Result<Statement, QueryError> {
        self.expect_word("table")?;
        let table = self.name()?;
        self.expect_symbol('(')?;
        let mut columns = Vec::new();
        let mut primary_key = None;
        loop {
            let key = if self.word("primary") {
                self.expect_word("key")?;
                self.expect_symbol('(')?;
                let key = self.name()?;
                self.expect_symbol(')')?;
                Some(key)
            } else {
                let name = self.name()?;
                let ty = match self.name()?.as_str() {
                    "uint64" => Type::Uint64,
                    "bigint" => Type::Int64,
                    "text" => Type::Text,
                    "boolean" | "bool" => Type::Bool,
                    _ => {
                        return Err(QueryError::syntax(
                            "supported types are UINT64, BIGINT, TEXT, and BOOLEAN",
                        ));
                    }
                };
                let nullable = if self.word("not") {
                    self.expect_word("null")?;
                    false
                } else {
                    self.word("null");
                    true
                };
                let key = if self.word("primary") {
                    self.expect_word("key")?;
                    Some(name.clone())
                } else {
                    None
                };
                columns.push(ColumnDef { name, ty, nullable });
                key
            };
            if let Some(key) = key
                && primary_key.replace(key).is_some()
            {
                return Err(QueryError::syntax("expected only one primary key"));
            }
            if !self.symbol(',') {
                break;
            }
        }
        self.expect_symbol(')')?;
        let primary_key =
            primary_key.ok_or_else(|| QueryError::syntax("a UINT64 primary key is required"))?;
        if let Some(column) = columns.iter_mut().find(|column| column.name == primary_key) {
            column.nullable = false;
        }
        let splits = if self.word("split") {
            self.expect_word("at")?;
            self.parenthesized(Self::unsigned)?
        } else {
            Vec::new()
        };
        Ok(Statement::Create {
            table,
            definition: TableDef {
                columns,
                primary_key,
                splits,
            },
        })
    }

    fn insert(&mut self, upsert: bool) -> Result<Statement, QueryError> {
        self.expect_word("into")?;
        let table = self.name()?;
        let columns = if self.tokens.peek() == Some(&Token::Symbol('(')) {
            Some(self.parenthesized(Self::name)?)
        } else {
            None
        };
        self.expect_word("values")?;
        let rows = self.list(|parser| parser.parenthesized(Self::literal))?;
        Ok(Statement::Insert {
            table,
            columns,
            rows,
            upsert,
        })
    }

    fn literal(&mut self) -> Result<Literal, QueryError> {
        match self.tokens.next() {
            Some(Token::Number(value)) => Ok(Literal::Number(value)),
            Some(Token::Text(value)) => Ok(Literal::Text(value)),
            Some(Token::Word(word)) => match word.as_str() {
                "true" => Ok(Literal::Bool(true)),
                "false" => Ok(Literal::Bool(false)),
                "null" => Ok(Literal::Null),
                _ => Err(QueryError::syntax("expected a literal")),
            },
            _ => Err(QueryError::syntax("expected a literal")),
        }
    }

    fn filter(&mut self) -> Result<Filter, QueryError> {
        let column = self.name()?;
        let Some(Token::Operator(op)) = self.tokens.next() else {
            return Err(QueryError::syntax("expected a key comparison"));
        };
        Ok(Filter {
            column,
            op,
            key: self.unsigned()?,
        })
    }

    fn delete(&mut self) -> Result<Statement, QueryError> {
        self.expect_word("from")?;
        let table = self.name()?;
        self.expect_word("where")?;
        let filter = self.filter()?;
        if filter.op != Operator::Eq {
            return Err(QueryError::syntax("DELETE requires primary-key equality"));
        }
        Ok(Statement::Delete { table, filter })
    }

    fn select(&mut self) -> Result<Statement, QueryError> {
        let columns = if self.symbol('*') {
            None
        } else {
            Some(self.list(Self::name)?)
        };
        self.expect_word("from")?;
        let table = self.name()?;
        let mut filters = Vec::new();
        if self.word("where") {
            filters.push(self.filter()?);
            while self.word("and") {
                filters.push(self.filter()?);
            }
        }
        let order = if self.word("order") {
            self.expect_word("by")?;
            let key = self.name()?;
            self.word("asc");
            Some(key)
        } else {
            None
        };
        let limit = if self.word("limit") {
            Some(self.unsigned()?)
        } else {
            None
        };
        Ok(Statement::Select {
            table,
            columns,
            filters,
            order,
            limit,
        })
    }
}
