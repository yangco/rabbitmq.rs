//! AMQP 1.0 / JMS SQL-92 message selector evaluator.
//!
//! 对位: deps/rabbitmq_amqp_client + JMS spec §3.8 "Message Selection Syntax"
//! (the AMQP `apache.org:selector-filter:1.0` reuses JMS selector syntax).
//! Implemented subset (the JMS/AMQP-shaped part of SQL-92):
//!
//! ```text
//! expr     := or
//! or       := and ( OR and )*
//! and      := not ( AND not )*
//! not      := NOT not | comparison
//! comparison := additive [ ( = | <> | != | < | > | <= | >= ) additive
//!                         | IS [ NOT ] NULL
//!                         | [ NOT ] LIKE string
//!                         | [ NOT ] BETWEEN additive AND additive
//!                         | [ NOT ] IN ( additive (, additive)* ) ]
//! additive := multiplicative ( (+ | -) multiplicative )*
//! multiplicative := unary ( (* | /) unary )*
//! unary    := (- | +) unary | primary
//! primary  := number | string | TRUE | FALSE | NULL | identifier | ( expr )
//! ```
//!
//! NULL propagation follows SQL (tri-state). A message matches iff the
//! selector evaluates to TRUE; UNKNOWN (NULL) does not match.

use amqp10_codec::types::Value as AmqpValue;

// ── Values ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum Val {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

impl Val {
    fn as_num(&self) -> Option<f64> {
        match self {
            Val::Int(n) => Some(*n as f64),
            Val::Float(f) => Some(*f),
            _ => None,
        }
    }
}

/// Tri-state boolean for SQL NULL propagation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tri {
    True,
    False,
    Unknown,
}

// ── AST ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
enum CmpOp { Eq, Ne, Lt, Gt, Le, Ge }

#[derive(Debug, Clone)]
enum ArithOp { Add, Sub, Mul, Div }

#[derive(Debug, Clone)]
enum Expr {
    Cmp(Box<Expr>, CmpOp, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Like { val: Box<Expr>, pat: Box<Expr>, neg: bool },
    Between { val: Box<Expr>, lo: Box<Expr>, hi: Box<Expr>, neg: bool },
    In { val: Box<Expr>, list: Vec<Expr>, neg: bool },
    IsNull(Box<Expr>, bool /* neg */),
    Arith(Box<Expr>, ArithOp, Box<Expr>),
    Lit(Val),
    Ident(String),
}

// ── Tokenizer ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    Op(String),
    Comma,
    LParen,
    RParen,
    Eof,
}

fn tokenize(input: &str) -> Result<Vec<Tok>, String> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        // String literal: '...''...' (SQL '' escapes a quote).
        if c == '\'' {
            i += 1;
            let mut s = String::new();
            loop {
                if i >= chars.len() {
                    return Err("unterminated string literal".into());
                }
                if chars[i] == '\'' {
                    if i + 1 < chars.len() && chars[i + 1] == '\'' {
                        s.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            out.push(Tok::Str(s));
            continue;
        }
        // Number.
        if c.is_ascii_digit() || (c == '.' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit()) {
            let start = i;
            while i < chars.len() && chars[i].is_ascii_digit() {
                i += 1;
            }
            let mut is_float = false;
            if i < chars.len() && chars[i] == '.' {
                is_float = true;
                i += 1;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
            }
            let s: String = chars[start..i].iter().collect();
            if is_float {
                out.push(Tok::Float(s.parse().map_err(|_| format!("bad number: {s}"))?));
            } else {
                out.push(Tok::Int(s.parse().map_err(|_| format!("bad number: {s}"))?));
            }
            continue;
        }
        // Identifier (letter/underscore then letter/digit/underscore/_.: for
        // AMQP property names like `amqp.priority`, `JMSXGroupID`).
        if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() {
                let ch = chars[i];
                if ch.is_alphanumeric() || ch == '_' || ch == '.' {
                    i += 1;
                } else {
                    break;
                }
            }
            let s: String = chars[start..i].iter().collect();
            out.push(Tok::Ident(s));
            continue;
        }
        // Multi-char operators.
        let two: String = chars[i..].iter().take(2).collect();
        if matches!(two.as_str(), "<=" | ">=" | "<>" | "!=") {
            out.push(Tok::Op(two));
            i += 2;
            continue;
        }
        // Single-char operators / punctuation.
        match c {
            '=' | '<' | '>' | '+' | '-' | '*' | '/' => out.push(Tok::Op(c.to_string())),
            '(' => out.push(Tok::LParen),
            ')' => out.push(Tok::RParen),
            ',' => out.push(Tok::Comma),
            _ => return Err(format!("unexpected char: {c:?}")),
        }
        i += 1;
    }
    out.push(Tok::Eof);
    Ok(out)
}

// ── Parser (recursive descent) ──────────────────────────────────────────────

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> &Tok {
        &self.toks[self.pos]
    }
    fn bump(&mut self) -> Tok {
        let t = self.toks[self.pos].clone();
        if self.pos + 1 < self.toks.len() {
            self.pos += 1;
        }
        t
    }
    fn eat_ident_kw(&mut self, kw: &str) -> bool {
        if let Tok::Ident(s) = self.peek() {
            if s.eq_ignore_ascii_case(kw) {
                self.bump();
                return true;
            }
        }
        false
    }

    fn parse(&mut self) -> Result<Expr, String> {
        let e = self.parse_or()?;
        if !matches!(self.peek(), Tok::Eof) {
            return Err(format!("trailing tokens at {}", self.pos));
        }
        Ok(e)
    }

    fn parse_or(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_and()?;
        while self.eat_ident_kw("OR") {
            let right = self.parse_and()?;
            left = Expr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }
    fn parse_and(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_not()?;
        while self.eat_ident_kw("AND") {
            let right = self.parse_not()?;
            left = Expr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }
    fn parse_not(&mut self) -> Result<Expr, String> {
        if self.eat_ident_kw("NOT") {
            let inner = self.parse_not()?;
            return Ok(Expr::Not(Box::new(inner)));
        }
        self.parse_comparison()
    }
    fn parse_comparison(&mut self) -> Result<Expr, String> {
        let left = self.parse_additive()?;
        // IS [NOT] NULL
        if self.eat_ident_kw("IS") {
            let neg = self.eat_ident_kw("NOT");
            if !self.eat_ident_kw("NULL") {
                return Err("expected NULL after IS".into());
            }
            return Ok(Expr::IsNull(Box::new(left), neg));
        }
        // [NOT] LIKE / BETWEEN / IN
        let neg = self.eat_ident_kw("NOT");
        if self.eat_ident_kw("LIKE") {
            let pat = self.parse_additive()?;
            return Ok(Expr::Like { val: Box::new(left), pat: Box::new(pat), neg });
        }
        if self.eat_ident_kw("BETWEEN") {
            let lo = self.parse_additive()?;
            if !self.eat_ident_kw("AND") {
                return Err("expected AND in BETWEEN".into());
            }
            let hi = self.parse_additive()?;
            return Ok(Expr::Between { val: Box::new(left), lo: Box::new(lo), hi: Box::new(hi), neg });
        }
        if self.eat_ident_kw("IN") {
            if !matches!(self.peek(), Tok::LParen) {
                return Err("expected ( after IN".into());
            }
            self.bump();
            let mut list = Vec::new();
            loop {
                list.push(self.parse_additive()?);
                if matches!(self.peek(), Tok::Comma) {
                    self.bump();
                } else {
                    break;
                }
            }
            if !matches!(self.peek(), Tok::RParen) {
                return Err("expected ) closing IN list".into());
            }
            self.bump();
            return Ok(Expr::In { val: Box::new(left), list, neg });
        }
        if neg {
            return Err("NOT must be followed by LIKE/BETWEEN/IN".into());
        }
        // Comparison operators.
        if let Tok::Op(op) = self.peek().clone() {
            let cop = match op.as_str() {
                "=" => CmpOp::Eq,
                "<>" | "!=" => CmpOp::Ne,
                "<" => CmpOp::Lt,
                ">" => CmpOp::Gt,
                "<=" => CmpOp::Le,
                ">=" => CmpOp::Ge,
                _ => return Ok(left),
            };
            self.bump();
            let right = self.parse_additive()?;
            return Ok(Expr::Cmp(Box::new(left), cop, Box::new(right)));
        }
        Ok(left)
    }
    fn parse_additive(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_multiplicative()?;
        loop {
            let op = match self.peek() {
                Tok::Op(o) if o == "+" => ArithOp::Add,
                Tok::Op(o) if o == "-" => ArithOp::Sub,
                _ => break,
            };
            self.bump();
            let right = self.parse_multiplicative()?;
            left = Expr::Arith(Box::new(left), op, Box::new(right));
        }
        Ok(left)
    }
    fn parse_multiplicative(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_unary()?;
        loop {
            let op = match self.peek() {
                Tok::Op(o) if o == "*" => ArithOp::Mul,
                Tok::Op(o) if o == "/" => ArithOp::Div,
                _ => break,
            };
            self.bump();
            let right = self.parse_unary()?;
            left = Expr::Arith(Box::new(left), op, Box::new(right));
        }
        Ok(left)
    }
    fn parse_unary(&mut self) -> Result<Expr, String> {
        match self.peek() {
            Tok::Op(o) if o == "-" || o == "+" => {
                let sign = if o == "-" { -1.0 } else { 1.0 };
                self.bump();
                let inner = self.parse_unary()?;
                // -x = 0 - x ; +x = x
                if sign < 0.0 {
                    Ok(Expr::Arith(Box::new(Expr::Lit(Val::Int(0))), ArithOp::Sub, Box::new(inner)))
                } else {
                    Ok(inner)
                }
            }
            _ => self.parse_primary(),
        }
    }
    fn parse_primary(&mut self) -> Result<Expr, String> {
        match self.bump() {
            Tok::Int(n) => Ok(Expr::Lit(Val::Int(n))),
            Tok::Float(f) => Ok(Expr::Lit(Val::Float(f))),
            Tok::Str(s) => Ok(Expr::Lit(Val::Str(s))),
            Tok::LParen => {
                let e = self.parse_or()?;
                if !matches!(self.peek(), Tok::RParen) {
                    return Err("expected )".into());
                }
                self.bump();
                Ok(e)
            }
            Tok::Ident(s) => {
                if s.eq_ignore_ascii_case("TRUE") {
                    Ok(Expr::Lit(Val::Bool(true)))
                } else if s.eq_ignore_ascii_case("FALSE") {
                    Ok(Expr::Lit(Val::Bool(false)))
                } else if s.eq_ignore_ascii_case("NULL") {
                    Ok(Expr::Lit(Val::Null))
                } else {
                    Ok(Expr::Ident(s))
                }
            }
            t => Err(format!("unexpected token in primary: {t:?}")),
        }
    }
}

// ── Evaluator ───────────────────────────────────────────────────────────────

/// A compiled selector. Parse once, evaluate over many messages.
#[derive(Debug, Clone)]
pub struct Selector {
    ast: Expr,
}

impl Selector {
    pub fn parse(src: &str) -> Result<Self, String> {
        let toks = tokenize(src)?;
        let mut p = Parser { toks, pos: 0 };
        Ok(Selector { ast: p.parse()? })
    }

    /// Evaluate against a row of named values. `true` if the selector matches
    /// (evaluates TRUE); NULL/UNKNOWN and FALSE → no match.
    pub fn matches(&self, row: &Row) -> bool {
        matches!(self.eval_tri(&self.ast, row), Tri::True)
    }

    fn eval_tri(&self, e: &Expr, row: &Row) -> Tri {
        match e {
            Expr::Lit(v) => truthy(v),
            Expr::Ident(name) => truthy(&row.lookup(name).unwrap_or(Val::Null)),
            Expr::And(a, b) => {
                let l = self.eval_tri(a, row);
                let r = self.eval_tri(b, row);
                // FALSE dominates; else UNKNOWN if either unknown; else TRUE.
                if l == Tri::False || r == Tri::False {
                    Tri::False
                } else if l == Tri::Unknown || r == Tri::Unknown {
                    Tri::Unknown
                } else {
                    Tri::True
                }
            }
            Expr::Or(a, b) => {
                let l = self.eval_tri(a, row);
                let r = self.eval_tri(b, row);
                if l == Tri::True || r == Tri::True {
                    Tri::True
                } else if l == Tri::Unknown || r == Tri::Unknown {
                    Tri::Unknown
                } else {
                    Tri::False
                }
            }
            Expr::Not(a) => match self.eval_tri(a, row) {
                Tri::True => Tri::False,
                Tri::False => Tri::True,
                Tri::Unknown => Tri::Unknown,
            },
            Expr::Cmp(a, op, b) => cmp(&self.eval_val(a, row), op, &self.eval_val(b, row)),
            Expr::IsNull(a, neg) => {
                let is_null = matches!(self.eval_val(a, row), Val::Null);
                let res = if *neg { !is_null } else { is_null };
                if res { Tri::True } else { Tri::False }
            }
            Expr::Like { val, pat, neg } => {
                let v = self.eval_val(val, row);
                let p = self.eval_val(pat, row);
                match (v, p) {
                    (Val::Str(s), Val::Str(pat)) => {
                        let m = like_match(&s, &pat);
                        tri_bool(if *neg { !m } else { m })
                    }
                    _ => Tri::Unknown,
                }
            }
            Expr::Between { val, lo, hi, neg } => {
                let v = self.eval_val(val, row);
                let lo = self.eval_val(lo, row);
                let hi = self.eval_val(hi, row);
                let ge = cmp(&v, &CmpOp::Ge, &lo);
                let le = cmp(&v, &CmpOp::Le, &hi);
                let inside = and_tri(ge, le);
                if *neg {
                    not_tri(inside)
                } else {
                    inside
                }
            }
            Expr::In { val, list, neg } => {
                let v = self.eval_val(val, row);
                let mut found = Tri::False;
                for item in list {
                    let r = cmp(&v, &CmpOp::Eq, &self.eval_val(item, row));
                    if r == Tri::True {
                        found = Tri::True;
                        break;
                    }
                    if r == Tri::Unknown {
                        found = Tri::Unknown;
                    }
                }
                if *neg {
                    not_tri(found)
                } else {
                    found
                }
            }
            Expr::Arith(a, op, b) => {
                // Arithmetic appears inside comparisons; as a top-level
                // boolean it's a type error → UNKNOWN.
                let _ = (a, op, b);
                Tri::Unknown
            }
        }
    }

    fn eval_val(&self, e: &Expr, row: &Row) -> Val {
        match e {
            Expr::Lit(v) => v.clone(),
            Expr::Ident(name) => row.lookup(name).unwrap_or(Val::Null),
            Expr::Arith(a, op, b) => {
                let l = self.eval_val(a, row);
                let r = self.eval_val(b, row);
                arith(&l, op, &r)
            }
            Expr::Cmp(a, op, b) => {
                match cmp(&self.eval_val(a, row), op, &self.eval_val(b, row)) {
                    Tri::True => Val::Bool(true),
                    Tri::False => Val::Bool(false),
                    Tri::Unknown => Val::Null,
                }
            }
            _ => Val::Null,
        }
    }
}

fn truthy(v: &Val) -> Tri {
    match v {
        Val::Bool(b) => tri_bool(*b),
        Val::Null => Tri::Unknown,
        _ => Tri::Unknown,
    }
}
fn tri_bool(b: bool) -> Tri {
    if b { Tri::True } else { Tri::False }
}
fn and_tri(a: Tri, b: Tri) -> Tri {
    if a == Tri::False || b == Tri::False {
        Tri::False
    } else if a == Tri::Unknown || b == Tri::Unknown {
        Tri::Unknown
    } else {
        Tri::True
    }
}
fn not_tri(a: Tri) -> Tri {
    match a {
        Tri::True => Tri::False,
        Tri::False => Tri::True,
        Tri::Unknown => Tri::Unknown,
    }
}

fn cmp(a: &Val, op: &CmpOp, b: &Val) -> Tri {
    // NULL → Unknown.
    if matches!(a, Val::Null) || matches!(b, Val::Null) {
        return Tri::Unknown;
    }
    // Numeric comparison if both numeric.
    if let (Some(x), Some(y)) = (a.as_num(), b.as_num()) {
        return tri_bool(numeric_cmp(x, y, op));
    }
    // Bool comparison.
    if let (Val::Bool(x), Val::Bool(y)) = (a, b) {
        return tri_bool(bool_cmp(*x, *y, op));
    }
    // String comparison.
    if let (Val::Str(x), Val::Str(y)) = (a, b) {
        return tri_bool(str_cmp(x, y, op));
    }
    Tri::Unknown
}

fn numeric_cmp(x: f64, y: f64, op: &CmpOp) -> bool {
    match op {
        CmpOp::Eq => x == y,
        CmpOp::Ne => x != y,
        CmpOp::Lt => x < y,
        CmpOp::Gt => x > y,
        CmpOp::Le => x <= y,
        CmpOp::Ge => x >= y,
    }
}
fn bool_cmp(x: bool, y: bool, op: &CmpOp) -> bool {
    match op {
        CmpOp::Eq => x == y,
        CmpOp::Ne => x != y,
        _ => false,
    }
}
fn str_cmp(x: &str, y: &str, op: &CmpOp) -> bool {
    match op {
        CmpOp::Eq => x == y,
        CmpOp::Ne => x != y,
        CmpOp::Lt => x < y,
        CmpOp::Gt => x > y,
        CmpOp::Le => x <= y,
        CmpOp::Ge => x >= y,
    }
}

fn arith(a: &Val, op: &ArithOp, b: &Val) -> Val {
    match (a.as_num(), b.as_num()) {
        (Some(x), Some(y)) => {
            let r = match op {
                ArithOp::Add => x + y,
                ArithOp::Sub => x - y,
                ArithOp::Mul => x * y,
                ArithOp::Div => {
                    if y == 0.0 {
                        return Val::Null;
                    }
                    x / y
                }
            };
            if r.fract() == 0.0 && r.is_finite() {
                Val::Int(r as i64)
            } else {
                Val::Float(r)
            }
        }
        _ => Val::Null,
    }
}

/// SQL LIKE → regex. `%` → `.*`, `_` → `.`, everything else escaped.
fn like_match(s: &str, pat: &str) -> bool {
    let mut re = String::from("^");
    for c in pat.chars() {
        match c {
            '%' => re.push_str(".*"),
            '_' => re.push('.'),
            c if regex_syntax::is_meta_character(c) => {
                re.push('\\');
                re.push(c);
            }
            c => re.push(c),
        }
    }
    re.push('$');
    match regex::Regex::new(&re) {
        Ok(r) => r.is_match(s),
        Err(_) => false,
    }
}

// Minimal regex meta-char detection (avoids depending on regex_syntax crate).
mod regex_syntax {
    pub fn is_meta_character(c: char) -> bool {
        matches!(c, '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$' | '#')
    }
}

// ── Row (message properties) ────────────────────────────────────────────────

/// The named values a selector evaluates against: application-properties plus
/// a few standard AMQP/JMS properties.
#[derive(Debug, Default)]
pub struct Row {
    entries: std::collections::HashMap<String, Val>,
}

impl Row {
    pub fn new() -> Self {
        Self { entries: Default::default() }
    }
    pub fn insert(&mut self, k: impl Into<String>, v: Val) {
        self.entries.insert(k.into(), v);
    }
    pub fn insert_amqp(&mut self, k: &str, v: &AmqpValue) {
        if let Some(val) = amqp_to_val(v) {
            self.entries.insert(k.to_string(), val);
        }
    }
    pub fn lookup(&self, name: &str) -> Option<Val> {
        self.entries.get(name).cloned().or_else(|| {
            // Case-insensitive fallback for AMQP property names.
            self.entries
                .iter()
                .find_map(|(k, v)| k.eq_ignore_ascii_case(name).then(|| v.clone()))
        })
    }
}

fn amqp_to_val(v: &AmqpValue) -> Option<Val> {
    Some(match v {
        AmqpValue::Null => Val::Null,
        AmqpValue::Bool(b) => Val::Bool(*b),
        AmqpValue::Byte(n) => Val::Int(*n as i64),
        AmqpValue::Ubyte(n) => Val::Int(*n as i64),
        AmqpValue::Short(n) => Val::Int(*n as i64),
        AmqpValue::Ushort(n) => Val::Int(*n as i64),
        AmqpValue::Int(n) => Val::Int(*n as i64),
        AmqpValue::Uint(n) => Val::Int(*n as i64),
        AmqpValue::Long(n) => Val::Int(*n),
        AmqpValue::Ulong(n) => Val::Int(*n as i64),
        AmqpValue::Float(f) => Val::Float(*f as f64),
        AmqpValue::Double(f) => Val::Float(*f),
        AmqpValue::Str(s) | AmqpValue::Symbol(s) => Val::Str(s.clone()),
        AmqpValue::Binary(b) => Val::Str(String::from_utf8_lossy(b).into_owned()),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(pairs: &[(&str, Val)]) -> Row {
        let mut r = Row::new();
        for (k, v) in pairs {
            r.insert(*k, v.clone());
        }
        r
    }

    #[test]
    fn eq_str() {
        let s = Selector::parse("color = 'red'").unwrap();
        assert!(s.matches(&row(&[("color", Val::Str("red".into()))])));
        assert!(!s.matches(&row(&[("color", Val::Str("blue".into()))])));
    }

    #[test]
    fn numeric_compare_and_arith() {
        let s = Selector::parse("n + 1 > 5").unwrap();
        assert!(s.matches(&row(&[("n", Val::Int(5))])));
        assert!(!s.matches(&row(&[("n", Val::Int(4))])));
    }

    #[test]
    fn and_or_not() {
        let s = Selector::parse("a = 1 AND (b = 2 OR c = 3)").unwrap();
        assert!(s.matches(&row(&[("a", Val::Int(1)), ("b", Val::Int(2)), ("c", Val::Int(9))])));
        assert!(!s.matches(&row(&[("a", Val::Int(1)), ("b", Val::Int(9)), ("c", Val::Int(9))])));
        let s2 = Selector::parse("NOT (x = 'no')").unwrap();
        assert!(s2.matches(&row(&[("x", Val::Str("yes".into()))])));
        assert!(!s2.matches(&row(&[("x", Val::Str("no".into()))])));
    }

    #[test]
    fn like_wildcards() {
        let s = Selector::parse("name LIKE 'ab%'").unwrap();
        assert!(s.matches(&row(&[("name", Val::Str("abcde".into()))])));
        assert!(!s.matches(&row(&[("name", Val::Str("xab".into()))])));
        let s2 = Selector::parse("code LIKE 'a_c'").unwrap();
        assert!(s2.matches(&row(&[("code", Val::Str("abc".into()))])));
        assert!(!s2.matches(&row(&[("code", Val::Str("ac".into()))])));
        let s3 = Selector::parse("name NOT LIKE 'z%'").unwrap();
        assert!(s3.matches(&row(&[("name", Val::Str("aaa".into()))])));
    }

    #[test]
    fn between_and_in() {
        let s = Selector::parse("n BETWEEN 1 AND 10").unwrap();
        assert!(s.matches(&row(&[("n", Val::Int(5))])));
        assert!(!s.matches(&row(&[("n", Val::Int(20))])));
        let s2 = Selector::parse("c IN ('a','b','c')").unwrap();
        assert!(s2.matches(&row(&[("c", Val::Str("b".into()))])));
        assert!(!s2.matches(&row(&[("c", Val::Str("z".into()))])));
    }

    #[test]
    fn is_null_and_unknown() {
        let s = Selector::parse("missing IS NULL").unwrap();
        assert!(s.matches(&row(&[])));
        let s2 = Selector::parse("missing = 'x'").unwrap();
        assert!(!s2.matches(&row(&[]))); // UNKNOWN → no match
    }

    #[test]
    fn unknown_identifier_is_null() {
        let s = Selector::parse("priority > 3").unwrap();
        // priority absent → NULL → comparison UNKNOWN → no match.
        assert!(!s.matches(&row(&[])));
        assert!(s.matches(&row(&[("priority", Val::Int(5))])));
    }

    #[test]
    fn division_by_zero_yields_null() {
        // 1/0 = NULL → comparison UNKNOWN → no match (no panic).
        let s = Selector::parse("1 / 0 = 0").unwrap();
        assert!(!s.matches(&row(&[])));
    }

    #[test]
    fn precedence_arithmetic() {
        let s = Selector::parse("2 + 3 * 4 = 14").unwrap();
        assert!(s.matches(&row(&[])));
    }
}
