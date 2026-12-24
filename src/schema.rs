//! Avro-subset schema registry: one contract, versioned, validated at produce time.
use crate::json::{self, Json};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub struct SchemaRec {
    pub id: u32,
    pub subject: String,
    pub version: u32,
    pub schema: String,
}

#[derive(Default)]
pub struct Registry {
    pub next_id: u32,
    pub by_id: HashMap<u32, SchemaRec>,
    pub subjects: HashMap<String, Vec<u32>>,
}

#[derive(Clone, Debug)]
pub enum AvroType {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Array(Box<AvroType>),
    Record(Vec<(String, AvroType)>),
    Union(Vec<AvroType>),
}

impl Registry {
    pub fn load(dir: &Path) -> Self {
        let mut reg = Registry {
            next_id: 1,
            ..Default::default()
        };
        let path = dir.join("schemas.jsonl");
        let Ok(text) = fs::read_to_string(path) else {
            return reg;
        };
        for line in text.lines() {
            if let Ok(v) = json::parse(line) {
                let id = v
                    .get("id")
                    .and_then(|n| match n {
                        json::Json::Num(x) => Some(*x as u32),
                        _ => None,
                    })
                    .unwrap_or(0);
                let version = v
                    .get("version")
                    .and_then(|n| match n {
                        json::Json::Num(x) => Some(*x as u32),
                        _ => None,
                    })
                    .unwrap_or(0);
                let subject = v
                    .get("subject")
                    .and_then(json::Json::as_str)
                    .unwrap_or("")
                    .to_string();
                let schema = v
                    .get("schema")
                    .and_then(json::Json::as_str)
                    .unwrap_or("")
                    .to_string();
                if id == 0 || subject.is_empty() || schema.is_empty() {
                    continue;
                }
                reg.next_id = reg.next_id.max(id + 1);
                reg.subjects.entry(subject.clone()).or_default().push(id);
                reg.by_id.insert(
                    id,
                    SchemaRec {
                        id,
                        subject,
                        version,
                        schema,
                    },
                );
            }
        }
        reg
    }

    pub fn persist_line(dir: &Path, rec: &SchemaRec) -> std::io::Result<()> {
        fs::create_dir_all(dir)?;
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join("schemas.jsonl"))?;
        writeln!(
            f,
            "{{\"id\":{},\"subject\":\"{}\",\"version\":{},\"schema\":\"{}\"}}",
            rec.id,
            crate::util::json_escape(&rec.subject),
            rec.version,
            crate::util::json_escape(&rec.schema)
        )
    }

    pub fn register(
        &mut self,
        dir: &Path,
        subject: &str,
        schema: &str,
        compat: &str,
    ) -> Result<SchemaRec, String> {
        parse_schema(schema)?;
        if let Some(ids) = self.subjects.get(subject) {
            if let Some(last) = ids.last().and_then(|id| self.by_id.get(id)) {
                if last.schema == schema {
                    return Ok(last.clone());
                }
                check_compat(compat, &last.schema, schema)?;
            }
        }
        let version = self
            .subjects
            .get(subject)
            .map(|v| v.len() as u32 + 1)
            .unwrap_or(1);
        let rec = SchemaRec {
            id: self.next_id,
            subject: subject.to_string(),
            version,
            schema: schema.to_string(),
        };
        self.next_id += 1;
        Self::persist_line(dir, &rec).map_err(|e| e.to_string())?;
        self.subjects
            .entry(subject.to_string())
            .or_default()
            .push(rec.id);
        self.by_id.insert(rec.id, rec.clone());
        Ok(rec)
    }

    pub fn latest(&self, subject: &str) -> Option<&SchemaRec> {
        self.subjects
            .get(subject)
            .and_then(|ids| ids.last())
            .and_then(|id| self.by_id.get(id))
    }

    pub fn resolve(&self, dataschema: &str) -> Option<&SchemaRec> {
        if let Some(id) = dataschema.strip_prefix("lumenmq://schemas/ids/") {
            return id.parse().ok().and_then(|id| self.by_id.get(&id));
        }
        let subject = dataschema
            .rsplit('/')
            .next()
            .unwrap_or(dataschema)
            .trim_end_matches(".avsc");
        self.latest(subject)
    }
}

pub fn parse_schema(schema: &str) -> Result<AvroType, String> {
    let v = json::parse(schema)?;
    parse_type(&v)
}

fn parse_type(v: &Json) -> Result<AvroType, String> {
    if let Some(s) = v.as_str() {
        return primitive(s);
    }
    if let Some(arr) = v.as_arr() {
        let mut out = Vec::new();
        for item in arr {
            out.push(parse_type(item)?);
        }
        return Ok(AvroType::Union(out));
    }
    let ty = v.get("type").ok_or("schema missing type")?;
    if let Some(s) = ty.as_str() {
        return match s {
            "record" => {
                let fields = v
                    .get("fields")
                    .and_then(Json::as_arr)
                    .ok_or("record missing fields")?;
                let mut out = Vec::new();
                for f in fields {
                    let name = f
                        .get("name")
                        .and_then(Json::as_str)
                        .ok_or("field missing name")?;
                    let ft = f.get("type").ok_or("field missing type")?;
                    out.push((name.to_string(), parse_type(ft)?));
                }
                Ok(AvroType::Record(out))
            }
            "array" => {
                let items = v.get("items").ok_or("array missing items")?;
                Ok(AvroType::Array(Box::new(parse_type(items)?)))
            }
            other => primitive(other),
        };
    }
    parse_type(ty)
}

fn primitive(s: &str) -> Result<AvroType, String> {
    Ok(match s {
        "null" => AvroType::Null,
        "boolean" => AvroType::Boolean,
        "int" => AvroType::Int,
        "long" => AvroType::Long,
        "float" => AvroType::Float,
        "double" => AvroType::Double,
        "bytes" => AvroType::Bytes,
        "string" => AvroType::String,
        other => return Err(format!("unsupported avro type {other}")),
    })
}

pub fn check_compat(mode: &str, old: &str, new: &str) -> Result<(), String> {
    let old_t = parse_schema(old)?;
    let new_t = parse_schema(new)?;
    match mode {
        "none" => Ok(()),
        "forward" => compatible(&new_t, &old_t),
        _ => compatible(&old_t, &new_t),
    }
}

fn compatible(reader_old: &AvroType, writer_new: &AvroType) -> Result<(), String> {
    match (reader_old, writer_new) {
        (AvroType::Record(old_f), AvroType::Record(new_f)) => {
            for (name, ty) in old_f {
                let Some((_, new_ty)) = new_f.iter().find(|(n, _)| n == name) else {
                    if matches!(ty, AvroType::Union(u) if u.iter().any(|t| matches!(t, AvroType::Null)))
                    {
                        continue;
                    }
                    return Err(format!("backward incompatible: missing field {name}"));
                };
                compatible(ty, new_ty)?;
            }
            Ok(())
        }
        (a, b) if std::mem::discriminant(a) == std::mem::discriminant(b) => Ok(()),
        (AvroType::Union(old_u), other)
            if old_u
                .iter()
                .any(|t| std::mem::discriminant(t) == std::mem::discriminant(other)) =>
        {
            Ok(())
        }
        _ => Err("backward incompatible: field type changed".into()),
    }
}

pub fn validate_json(schema: &str, data: &Json) -> Result<(), String> {
    validate_value(&parse_schema(schema)?, data)
}

fn validate_value(ty: &AvroType, data: &Json) -> Result<(), String> {
    match ty {
        AvroType::Null if matches!(data, Json::Null) => Ok(()),
        AvroType::Boolean if matches!(data, Json::Bool(_)) => Ok(()),
        AvroType::Int | AvroType::Long if matches!(data, Json::Num(_)) => Ok(()),
        AvroType::Float | AvroType::Double if matches!(data, Json::Num(_)) => Ok(()),
        AvroType::String | AvroType::Bytes if matches!(data, Json::Str(_)) => Ok(()),
        AvroType::Array(inner) => {
            let arr = data.as_arr().ok_or("expected array")?;
            for item in arr {
                validate_value(inner, item)?;
            }
            Ok(())
        }
        AvroType::Record(fields) => {
            for (name, ft) in fields {
                match data.get(name) {
                    Some(v) => validate_value(ft, v)?,
                    None if matches!(ft, AvroType::Union(u) if u.iter().any(|t| matches!(t, AvroType::Null))) =>
                        {}
                    None => return Err(format!("missing field {name}")),
                }
            }
            Ok(())
        }
        AvroType::Union(opts) => {
            for opt in opts {
                if validate_value(opt, data).is_ok() {
                    return Ok(());
                }
            }
            Err("value matches no union branch".into())
        }
        _ => Err("value does not match schema".into()),
    }
}

pub fn decode_confluent(payload: &[u8]) -> Option<(u32, &[u8])> {
    if payload.len() >= 5 && payload[0] == 0 {
        let id = u32::from_be_bytes(payload[1..5].try_into().ok()?);
        Some((id, &payload[5..]))
    } else {
        None
    }
}

pub fn validate_avro(schema: &str, payload: &[u8]) -> Result<(), String> {
    let ty = parse_schema(schema)?;
    let mut i = 0;
    read_value(&ty, payload, &mut i)?;
    if i != payload.len() {
        return Err("avro payload has trailing bytes".into());
    }
    Ok(())
}

fn read_value(ty: &AvroType, buf: &[u8], i: &mut usize) -> Result<(), String> {
    match ty {
        AvroType::Null => Ok(()),
        AvroType::Boolean => {
            *i += 1;
            if *i > buf.len() {
                Err("truncated avro".into())
            } else {
                Ok(())
            }
        }
        AvroType::Int | AvroType::Long => {
            let _ = read_long(buf, i)?;
            Ok(())
        }
        AvroType::Float => {
            *i += 4;
            if *i > buf.len() {
                Err("truncated avro".into())
            } else {
                Ok(())
            }
        }
        AvroType::Double => {
            *i += 8;
            if *i > buf.len() {
                Err("truncated avro".into())
            } else {
                Ok(())
            }
        }
        AvroType::Bytes | AvroType::String => {
            let n = read_long(buf, i)? as usize;
            *i += n;
            if *i > buf.len() {
                Err("truncated avro".into())
            } else {
                Ok(())
            }
        }
        AvroType::Array(inner) => loop {
            let n = read_long(buf, i)?;
            if n == 0 {
                return Ok(());
            }
            for _ in 0..n {
                read_value(inner, buf, i)?;
            }
        },
        AvroType::Record(fields) => {
            for (_, ft) in fields {
                read_value(ft, buf, i)?;
            }
            Ok(())
        }
        AvroType::Union(opts) => {
            let idx = read_long(buf, i)? as usize;
            let branch = opts.get(idx).ok_or("bad union index")?;
            read_value(branch, buf, i)
        }
    }
}

fn read_long(buf: &[u8], i: &mut usize) -> Result<i64, String> {
    let mut result = 0u64;
    let mut shift = 0;
    loop {
        let b = *buf.get(*i).ok_or("truncated avro")?;
        *i += 1;
        result |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err("bad avro varint".into());
        }
    }
    Ok(((result >> 1) as i64) ^ -((result & 1) as i64))
}

pub fn registry_path(data_dir: &Path) -> PathBuf {
    data_dir.to_path_buf()
}
