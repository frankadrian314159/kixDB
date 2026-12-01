//! `.j.j`, `.j.jd` and `.j.k`: q values as JSON text and back.
use crate::engine::rows;
use crate::error::{KError, KResult};
use crate::sym::resolve;
use crate::types::*;
use serde_json::Value;
use std::io::Write;
use std::sync::Arc;

/// `x` as JSON, floats to `\P` digits. Infinities are written `inf` and `-inf`, as kdb+ does, or with `null_infinities`
/// as `null`.
pub fn write(x: &K, null_infinities: bool) -> String {
    let mut json = Json { out: Vec::new(), null_infinities };
    json.value(x);
    String::from_utf8(json.out).expect("JSON is text")
}

/// The text so far: everything is written into it, as it is read.
struct Json {
    out: Vec<u8>,
    null_infinities: bool,
}

impl Json {
    fn plain(&mut self, text: &str) {
        self.out.extend_from_slice(text.as_bytes());
    }

    fn quoted(&mut self, text: &str) {
        serde_json::to_writer(&mut self.out, text).expect("memory takes any text");
    }

    /// `count` things between `ends`, with commas between them.
    fn between(&mut self, ends: [u8; 2], count: usize, mut each: impl FnMut(&mut Self, usize)) {
        self.out.push(ends[0]);
        for i in 0..count {
            if i > 0 {
                self.out.push(b',');
            }
            each(self, i);
        }
        self.out.push(ends[1]);
    }

    fn infinity(&mut self, negative: bool) {
        self.plain(match (self.null_infinities, negative) {
            (true, _) => "null",
            (false, true) => "-inf",
            (false, false) => "inf",
        });
    }

    fn whole(&mut self, v: i64, top: i64) {
        match v {
            v if v == top => self.infinity(false),
            v if v == -top => self.infinity(true),
            v if v < -top => self.plain("null"),
            v => write!(self.out, "{v}").expect("memory takes any text"),
        }
    }

    fn float(&mut self, v: f64) {
        match v {
            v if v.is_nan() => self.plain("null"),
            v if v.is_infinite() => self.infinity(v < 0.0),
            v => self.plain(&crate::display::float(v)),
        }
    }

    /// Dates are written with dashes, and a null time is empty.
    fn time(&mut self, x: &K, dashes: usize) {
        match x.is_null() {
            true => self.quoted(""),
            false => self.quoted(&x.cell_text().trim_end_matches('m').replacen('.', "-", dashes)),
        }
    }

    /// The rows of a table, as objects with its columns' names.
    fn table(&mut self, t: &Flip) {
        let names: Vec<&str> = t.cols.iter().map(|&c| resolve(c)).collect();
        self.between(*b"[]", t.nrows(), |json, r| {
            json.between(*b"{}", names.len(), |json, c| {
                json.quoted(names[c]);
                json.out.push(b':');
                json.value(&t.vals[c].get_atom(r));
            })
        });
    }

    fn value(&mut self, x: &K) {
        match x {
            K::Null => self.plain("null"),
            K::Bool(b) => self.plain(if *b { "true" } else { "false" }),
            K::Byte(b) => self.quoted(&format!("{b:02x}")),
            K::Short(v) => self.whole(i64::from(*v), i64::from(INF_SHORT)),
            K::Int(v) => self.whole(i64::from(*v), i64::from(INF_INT)),
            K::Long(v) => self.whole(*v, INF_LONG),
            K::Real(v) => self.float(f64::from(*v)),
            K::Float(v) => self.float(*v),
            K::Char(c) => self.quoted((*c as char).encode_utf8(&mut [0; 4])),
            K::Sym(s) => self.quoted(resolve(*s)),
            K::Guid(_) | K::Minute(_) | K::Second(_) | K::Time(_) | K::Timespan(_) => self.time(x, 0),
            K::Month(_) => self.time(x, 1),
            K::Date(_) | K::Timestamp(_) | K::Datetime(_) => self.time(x, 2),
            K::Enum(_, v) => self.value(v),
            K::Vector(v @ ColVec::Char(..)) => self.quoted(&v.as_str().unwrap_or_default()),
            K::Vector(v) => self.between(*b"[]", v.len(), |json, i| json.value(&v.get_atom(i))),
            K::Table(t) => self.table(t),
            K::KeyedTable(t) => self.table(&t.unkey()),
            K::Dict(d) => {
                let nth = |side: &K, i: usize| crate::engine::ops::index_k(side, &[Some(K::Long(i as i64))]).unwrap_or(K::Null);
                self.between(*b"{}", d.keys.count(), |json, i| {
                    let key = nth(&d.keys, i);
                    json.quoted(&key.as_str().unwrap_or_else(|| key.cell_text()));
                    json.out.push(b':');
                    json.value(&nth(&d.vals, i));
                })
            }
            K::Func(f) => self.quoted(&f.source_text()),
        }
    }
}

/// The q value of JSON: numbers are floats, strings char lists, objects dictionaries, and objects alike a table.
fn value(json: Value) -> K {
    match json {
        Value::Null => K::Float(f64::NAN),
        Value::Bool(b) => K::Bool(b),
        Value::Number(n) => K::Float(n.as_f64().unwrap_or(f64::NAN)),
        Value::String(s) => K::string(&s),
        Value::Array(items) => rows::collapse(items.into_iter().map(value).collect()),
        Value::Object(fields) => {
            let (names, values): (Vec<_>, Vec<_>) = fields.into_iter().map(|(k, v)| (crate::sym::intern(&k), value(v))).unzip();
            let keys = Box::new(K::Vector(ColVec::Sym(Attr::None, Arc::new(names))));
            K::Dict(Arc::new(Dict { keys, vals: Box::new(rows::collapse(values)) }))
        }
    }
}

pub fn read(text: &str) -> KResult<K> {
    serde_json::from_str(text).map(value).map_err(|e| KError::new("parse", format!("not JSON: {e}")))
}
