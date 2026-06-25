//! Generates `amqp-codec/src/generated.rs` from the machine-readable AMQP
//! 0-9-1 spec (`amqp-rabbitmq-0.9.1.json`, RabbitMQ extensions included).
//!
//! 对位: deps/rabbitmq_codegen/amqp_codegen.py — emits method enums, per-method
//! argument structs with bit-packed encode/decode, and content-header property
//! structs.
//!
//! Run: `cargo run -p amqp-codec-gen -- [spec.json] [out.rs]`
//! Defaults: spec = rabbitmq-server/deps/rabbitmq_codegen/amqp-rabbitmq-0.9.1.json
//!           out  = amqp-codec/src/generated.rs

use std::collections::HashMap;
use std::fs;
use std::process::ExitCode;

use serde::Deserialize;

// ---- spec model ------------------------------------------------------------

#[derive(Deserialize, Debug)]
struct Spec {
    #[serde(rename = "major-version")]
    major: u16,
    #[serde(rename = "minor-version")]
    minor: u16,
    revision: u16,
    domains: Vec<[String; 2]>, // [domain-name, base-type]
    constants: Vec<Constant>,
    classes: Vec<Class>,
}

#[derive(Deserialize, Debug)]
#[allow(dead_code)]
struct Constant {
    name: String,
    value: serde_json::Value,
    #[serde(default)]
    class: Option<String>,
    #[serde(default)]
    method: Option<String>,
}

#[derive(Deserialize, Debug)]
struct Class {
    id: u16,
    name: String,
    methods: Vec<Method>,
    #[serde(default)]
    properties: Vec<Field>,
}

#[derive(Deserialize, Debug)]
#[allow(dead_code)]
struct Method {
    id: u16,
    name: String,
    #[serde(default)]
    synchronous: bool,
    #[serde(default)]
    content: bool,
    arguments: Vec<Field>,
}

#[derive(Deserialize, Debug)]
struct Field {
    name: String,
    #[serde(default)]
    r#type: Option<String>,
    #[serde(default)]
    domain: Option<String>,
}

// ---- name conversion -------------------------------------------------------

fn pascal(s: &str) -> String {
    // Split on '.' or '-' and capitalize each segment.
    s.split(['.', '-'])
        .map(|seg| {
            let mut c = seg.chars();
            match c.next() {
                Some(first) => first.to_ascii_uppercase().to_string() + c.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

fn snake(s: &str) -> String {
    // kebab/dotted -> snake_case
    s.replace(['.', '-'], "_")
}

const KEYWORDS: &[&str] = &[
    "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn", "for",
    "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return",
    "self", "Self", "static", "struct", "super", "trait", "true", "type", "unsafe", "use", "where",
    "while", "async", "await", "dyn", "abstract", "become", "box", "do", "final", "macro",
    "override", "priv", "typeof", "unsized", "virtual", "yield", "try",
];

fn field_name(s: &str) -> String {
    let sn = snake(s);
    if KEYWORDS.contains(&sn.as_str()) {
        format!("{sn}_")
    } else {
        sn
    }
}

// ---- base type info --------------------------------------------------------

/// Rust field type + (read_fn, write_fn) for a resolved base type.
fn base_type(t: &str) -> Option<(&'static str, &'static str, &'static str)> {
    // (rust_type, read_fn, write_fn)
    Some(match t {
        "octet" => ("u8", "read_octet", "write_octet"),
        "short" => ("u16", "read_short", "write_short"),
        "long" => ("u32", "read_long", "write_long"),
        "longlong" => ("u64", "read_longlong", "write_longlong"),
        "timestamp" => ("u64", "read_longlong", "write_longlong"),
        "shortstr" => ("String", "read_shortstr", "write_shortstr"),
        "longstr" => ("Vec<u8>", "read_longstr", "write_longstr"),
        "table" => ("crate::domain::FieldTable", "read_table", "write_table"),
        _ => return None,
    })
}

/// Scalar base types are `Copy`; write fns take them by value. Reference types
/// (`String`/`Vec`/`FieldTable`) are passed by reference and coerce to the
/// write fn's `&str` / `&[u8]` / `&FieldTable` parameter.
fn is_scalar(base: &str) -> bool {
    matches!(
        base,
        "octet" | "short" | "long" | "longlong" | "timestamp"
    )
}

/// Expression to pass a struct field to a write fn.
fn pass_field(base: &str, field: &str) -> String {
    if is_scalar(base) {
        format!("self.{field}")
    } else {
        format!("&self.{field}")
    }
}

/// Expression to pass an `Option`-unwrapped `&field` binding `v` to a write fn.
fn pass_option_ref(base: &str) -> &'static str {
    if is_scalar(base) {
        "*v"
    } else {
        "v"
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let spec_path = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "rabbitmq-server/deps/rabbitmq_codegen/amqp-rabbitmq-0.9.1.json".into());
    let out_path = args
        .get(2)
        .cloned()
        .unwrap_or_else(|| "amqp-codec/src/generated.rs".into());

    let raw = match fs::read_to_string(&spec_path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: cannot read spec {spec_path}: {e}");
            return ExitCode::FAILURE;
        }
    };
    let spec: Spec = match serde_json::from_str(&raw) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: cannot parse spec: {e}");
            return ExitCode::FAILURE;
        }
    };

    let domains: HashMap<String, String> = spec
        .domains
        .iter()
        .map(|[n, t]| (n.clone(), t.clone()))
        .collect();

    let out = generate(&spec, &domains);
    let nbytes = out.len();
    if let Err(e) = fs::write(&out_path, out) {
        eprintln!("error: cannot write {out_path}: {e}");
        return ExitCode::FAILURE;
    }
    println!("wrote {out_path} ({nbytes} bytes)");
    ExitCode::SUCCESS
}

// ---- generation ------------------------------------------------------------

fn resolve_base<'a>(field: &Field, domains: &'a HashMap<String, String>) -> String {
    if let Some(t) = &field.r#type {
        t.clone()
    } else if let Some(d) = &field.domain {
        domains
            .get(d)
            .cloned()
            .unwrap_or_else(|| panic!("unknown domain {d}"))
    } else {
        panic!("field {} has neither type nor domain", field.name)
    }
}

fn generate(spec: &Spec, domains: &HashMap<String, String>) -> String {
    let mut o = String::new();
    header(&mut o, spec);

    // constants
    constants(&mut o, &spec.constants);

    // content header property structs
    for class in &spec.classes {
        if !class.properties.is_empty() {
            properties_struct(&mut o, class, domains);
        }
    }

    // per-method argument structs
    for class in &spec.classes {
        for method in &class.methods {
            method_struct(&mut o, class, method, domains);
        }
    }

    // top-level method enum
    method_enum(&mut o, &spec.classes, domains);

    o
}

fn header(o: &mut String, spec: &Spec) {
    o.push_str("// AUTO-GENERATED by `amqp-codec-gen` from amqp-rabbitmq-0.9.1.json.\n");
    o.push_str("// DO NOT EDIT. Re-run: cargo run -p amqp-codec-gen\n");
    o.push_str("//\n");
    o.push_str(&format!(
        "// Source spec: AMQP {}.{}.{} (RabbitMQ extensions)\n\n",
        spec.major, spec.minor, spec.revision
    ));
    o.push_str("#![allow(dead_code, clippy::needless_borrow, clippy::needless_range_loop)]\n");
    o.push_str("use bytes::BufMut;\n\n");
    o.push_str("use crate::domain::*;\n");
    o.push_str("use crate::error::{DecodeError, DecodeResult};\n\n");
}

#[allow(dead_code)]
fn constants(_o: &mut String, _consts: &[Constant]) {
    // Frame constants live in amqp_codec::lib (u8); reply codes are added as
    // needed in later phases. Intentionally a no-op so the spec model still
    // parses the `constants` array.
}

fn properties_struct(o: &mut String, class: &Class, domains: &HashMap<String, String>) {
    let cname = pascal(&class.name);
    o.push_str(&format!(
        "// ---- content header properties for class '{}' (id {}) ----\n\n",
        class.name, class.id
    ));
    o.push_str("#[derive(Debug, Clone, Default, PartialEq)]\n");
    o.push_str(&format!("pub struct {cname}Properties {{\n"));
    for p in &class.properties {
        let base = resolve_base(p, domains);
        let (ty, _, _) = base_type(&base).expect("bad property base type");
        o.push_str(&format!("    pub {}: Option<{}>,\n", field_name(&p.name), ty));
    }
    o.push_str("}\n\n");

    o.push_str(&format!("impl {cname}Properties {{\n"));
    o.push_str(&format!("    pub const CLASS_ID: u16 = {};\n", class.id));
    o.push_str(&format!("    pub const PROP_COUNT: usize = {};\n\n", class.properties.len()));

    // encode
    o.push_str("    pub fn encode<B: BufMut>(&self, w: &mut B) {\n");
    o.push_str("        let present: [bool; Self::PROP_COUNT] = [\n");
    for p in &class.properties {
        o.push_str(&format!("            self.{}.is_some(),\n", field_name(&p.name)));
    }
    o.push_str("        ];\n");
    o.push_str("        let mut i = 0usize;\n");
    o.push_str("        while i < present.len() {\n");
    o.push_str("            let chunk = (present.len() - i).min(15);\n");
    o.push_str("            let mut word: u16 = 0;\n");
    o.push_str("            for j in 0..chunk {\n");
    o.push_str("                if present[i + j] { word |= 1 << (14 - j); }\n");
    o.push_str("            }\n");
    o.push_str("            i += chunk;\n");
    o.push_str("            if i < present.len() { word |= 1 << 15; }\n");
    o.push_str("            w.put_u16(word);\n");
    o.push_str("        }\n");
    for p in &class.properties {
        let base = resolve_base(p, domains);
        let (_, _, write) = base_type(&base).unwrap();
        o.push_str(&format!(
            "        if let Some(v) = &self.{} {{ {write}(w, {}); }}\n",
            field_name(&p.name),
            pass_option_ref(&base)
        ));
    }
    o.push_str("    }\n\n");

    // decode
    o.push_str("    pub fn decode(r: &mut &[u8]) -> DecodeResult<Self> {\n");
    o.push_str("        let mut present = vec![false; Self::PROP_COUNT];\n");
    o.push_str("        let mut idx = 0usize;\n");
    o.push_str("        loop {\n");
    o.push_str("            let word = read_short(r)?;\n");
    o.push_str("            for j in 0..15 {\n");
    o.push_str("                if idx >= Self::PROP_COUNT { break; }\n");
    o.push_str("                present[idx] = (word & (1 << (14 - j))) != 0;\n");
    o.push_str("                idx += 1;\n");
    o.push_str("            }\n");
    o.push_str("            if (word & (1 << 15)) == 0 { break; }\n");
    o.push_str("        }\n");
    o.push_str("        let mut s = Self::default();\n");
    for (i, p) in class.properties.iter().enumerate() {
        let base = resolve_base(p, domains);
        let (_, read, _) = base_type(&base).unwrap();
        o.push_str(&format!(
            "        if present[{i}] {{ s.{} = Some({read}(r)?); }}\n",
            field_name(&p.name)
        ));
    }
    o.push_str("        Ok(s)\n");
    o.push_str("    }\n");
    o.push_str("}\n\n");
}

fn method_struct(o: &mut String, class: &Class, method: &Method, domains: &HashMap<String, String>) {
    if method.arguments.is_empty() {
        return; // unit variant, no args struct needed
    }
    let vname = format!("{}{}", pascal(&class.name), pascal(&method.name));
    o.push_str(&format!(
        "// {}.{}, class {} method {}{}\n",
        class.name,
        method.name,
        class.id,
        method.id,
        if method.content { " (content)" } else { "" }
    ));
    o.push_str("#[derive(Debug, Clone, Default, PartialEq)]\n");
    o.push_str(&format!("pub struct {vname}Args {{\n"));
    for a in &method.arguments {
        let base = resolve_base(a, domains);
        if base == "bit" {
            o.push_str(&format!("    pub {}: bool,\n", field_name(&a.name)));
        } else {
            let (ty, _, _) = base_type(&base).unwrap();
            o.push_str(&format!("    pub {}: {},\n", field_name(&a.name), ty));
        }
    }
    o.push_str("}\n\n");

    o.push_str(&format!("impl {vname}Args {{\n"));
    o.push_str(&format!(
        "    pub const CLASS_ID: u16 = {};\n",
        class.id
    ));
    o.push_str(&format!("    pub const METHOD_ID: u16 = {};\n\n", method.id));

    // encode — bit packing
    o.push_str("    pub fn encode<B: BufMut>(&self, w: &mut B) {\n");
    let mut i = 0;
    let args = &method.arguments;
    while i < args.len() {
        if resolve_base(&args[i], domains) == "bit" {
            // gather consecutive bits
            let mut j = i;
            o.push_str("        let mut bits: u8 = 0;\n");
            while j < args.len() && resolve_base(&args[j], domains) == "bit" {
                let bit_idx = j - i; // 0-based within this group
                o.push_str(&format!(
                    "        if self.{} {{ bits |= 1 << {bit_idx}; }}\n",
                    field_name(&args[j].name)
                ));
                j += 1;
            }
            o.push_str("        w.put_u8(bits);\n");
            i = j;
        } else {
            let base = resolve_base(&args[i], domains);
            let (_, _, write) = base_type(&base).unwrap();
            o.push_str(&format!(
                "        {write}(w, {});\n",
                pass_field(&base, &field_name(&args[i].name))
            ));
            i += 1;
        }
    }
    o.push_str("    }\n\n");

    // decode
    o.push_str("    pub fn decode(r: &mut &[u8]) -> DecodeResult<Self> {\n");
    i = 0;
    while i < args.len() {
        if resolve_base(&args[i], domains) == "bit" {
            let mut j = i;
            let group = format!("__bits{}", i);
            o.push_str(&format!("        let {group} = read_octet(r)?;\n"));
            while j < args.len() && resolve_base(&args[j], domains) == "bit" {
                let bit_idx = j - i;
                o.push_str(&format!(
                    "        let {} = {group} & (1 << {bit_idx}) != 0;\n",
                    field_name(&args[j].name)
                ));
                j += 1;
            }
            i = j;
        } else {
            let base = resolve_base(&args[i], domains);
            let (_, read, _) = base_type(&base).unwrap();
            o.push_str(&format!(
                "        let {} = {read}(r)?;\n",
                field_name(&args[i].name)
            ));
            i += 1;
        }
    }
    o.push_str("        Ok(Self {\n");
    for a in args {
        o.push_str(&format!("            {}: {},\n", field_name(&a.name), field_name(&a.name)));
    }
    o.push_str("        })\n");
    o.push_str("    }\n");
    o.push_str("}\n\n");
}

fn method_enum(o: &mut String, classes: &[Class], _domains: &HashMap<String, String>) {
    o.push_str("// ---- top-level AMQP method enum ----\n\n");
    o.push_str("#[derive(Debug, Clone, PartialEq)]\n");
    o.push_str("pub enum AmqpMethod {\n");
    for class in classes {
        for method in &class.methods {
            let vname = format!("{}{}", pascal(&class.name), pascal(&method.name));
            if method.arguments.is_empty() {
                o.push_str(&format!("    {vname},\n"));
            } else {
                o.push_str(&format!("    {vname}({vname}Args),\n"));
            }
        }
    }
    o.push_str("}\n\n");

    // class_id / method_id / has_content
    o.push_str("impl AmqpMethod {\n");
    o.push_str("    pub fn class_id(&self) -> u16 {\n        match self {\n");
    for class in classes {
        let pats: Vec<String> = class
            .methods
            .iter()
            .map(|m| {
                let v = format!("{}{}", pascal(&class.name), pascal(&m.name));
                if m.arguments.is_empty() {
                    format!("AmqpMethod::{v}")
                } else {
                    format!("AmqpMethod::{v}(_)")
                }
            })
            .collect();
        o.push_str(&format!("            {} => {},\n", pats.join(" | "), class.id));
    }
    o.push_str("        }\n    }\n\n");

    o.push_str("    pub fn method_id(&self) -> u16 {\n        match self {\n");
    for class in classes {
        for method in &class.methods {
            let vname = format!("{}{}", pascal(&class.name), pascal(&method.name));
            if method.arguments.is_empty() {
                o.push_str(&format!("            AmqpMethod::{vname} => {},\n", method.id));
            } else {
                o.push_str(&format!("            AmqpMethod::{vname}(_) => {},\n", method.id));
            }
        }
    }
    o.push_str("        }\n    }\n\n");

    let content_pats: Vec<String> = classes
        .iter()
        .flat_map(|class| {
            class.methods.iter().filter_map(move |m| {
                if !m.content {
                    return None;
                }
                let v = format!("{}{}", pascal(&class.name), pascal(&m.name));
                if m.arguments.is_empty() {
                    Some(format!("AmqpMethod::{v}"))
                } else {
                    Some(format!("AmqpMethod::{v}(_)"))
                }
            })
        })
        .collect();
    o.push_str("    pub fn has_content(&self) -> bool {\n");
    if content_pats.is_empty() {
        o.push_str("        false\n");
    } else {
        o.push_str(&format!(
            "        matches!(self, {})\n",
            content_pats.join(" | ")
        ));
    }
    o.push_str("    }\n\n");

    // encode_args
    o.push_str("    pub fn encode_args<B: BufMut>(&self, w: &mut B) {\n        match self {\n");
    for class in classes {
        for method in &class.methods {
            let vname = format!("{}{}", pascal(&class.name), pascal(&method.name));
            if method.arguments.is_empty() {
                o.push_str(&format!("            AmqpMethod::{vname} => {{}}\n"));
            } else {
                o.push_str(&format!("            AmqpMethod::{vname}(a) => a.encode(w)\n"));
            }
            o.push(',');
        }
    }
    o.push_str("        }\n    }\n\n");

    // decode dispatch
    o.push_str(
        "    pub fn decode(class_id: u16, method_id: u16, r: &mut &[u8]) -> DecodeResult<Self> {\n",
    );
    o.push_str("        match (class_id, method_id) {\n");
    for class in classes {
        for method in &class.methods {
            let vname = format!("{}{}", pascal(&class.name), pascal(&method.name));
            if method.arguments.is_empty() {
                o.push_str(&format!(
                    "            ({}, {}) => Ok(AmqpMethod::{vname}),\n",
                    class.id, method.id
                ));
            } else {
                o.push_str(&format!(
                    "            ({}, {}) => Ok(AmqpMethod::{vname}({vname}Args::decode(r)?)),\n",
                    class.id, method.id
                ));
            }
        }
    }
    o.push_str("            (c, m) => Err(DecodeError::UnknownMethod { class: c, method: m }),\n");
    o.push_str("        }\n    }\n");
    o.push_str("}\n\n");

    // Enumerate every method as a default-constructed instance, so tests can
    // round-trip all 66 methods without hand-maintaining a list.
    o.push_str("/// All AMQP methods, each built with default argument values.\n");
    o.push_str("/// Used by the codec round-trip tests to cover every method.\n");
    o.push_str("pub fn default_methods() -> Vec<AmqpMethod> {\n    vec![\n");
    for class in classes {
        for method in &class.methods {
            let vname = format!("{}{}", pascal(&class.name), pascal(&method.name));
            if method.arguments.is_empty() {
                o.push_str(&format!("        AmqpMethod::{vname},\n"));
            } else {
                o.push_str(&format!("        AmqpMethod::{vname}({vname}Args::default()),\n"));
            }
        }
    }
    o.push_str("    ]\n}\n");
}
