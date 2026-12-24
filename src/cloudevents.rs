//! CloudEvents 1.0 envelope. Kafka uses binary ce-* headers; native and SQS use structured JSON.
use crate::broker::Broker;
use crate::json::{self, Json};
use crate::schema;
use crate::util::json_escape;

pub struct Event {
    pub specversion: String,
    pub id: String,
    pub source: String,
    pub ty: String,
    pub dataschema: String,
    pub datacontenttype: String,
    pub data: Vec<u8>,
    pub structured: bool,
}

pub fn admit(
    broker: &Broker,
    topic: &str,
    value: Vec<u8>,
    headers: Vec<(String, Vec<u8>)>,
) -> Result<(Vec<u8>, Vec<(String, Vec<u8>)>), String> {
    let mode = broker.live_cfg().cloudevents;
    if mode == "off" {
        return Ok((value, headers));
    }
    let kafka = headers.iter().any(|(k, _)| k == "__lumen_kafka");
    let mut headers = headers;
    headers.retain(|(k, _)| k != "__lumen_kafka");
    let event = if let Some(ev) = parse_structured(&value) {
        ev
    } else if let Some(ev) = parse_binary(&value, &headers) {
        ev
    } else if mode == "require" {
        return Err("cloudevents required: missing specversion, type, source, id".into());
    } else {
        wrap(broker, topic, &value, kafka)
    };
    validate_required(&event)?;
    validate_schema(broker, &event)?;
    if kafka {
        let mut out_headers = headers;
        upsert_ce(&mut out_headers, &event);
        Ok((event.data, out_headers))
    } else {
        Ok((structured_bytes(&event), headers))
    }
}

fn wrap(broker: &Broker, topic: &str, value: &[u8], kafka: bool) -> Event {
    let id = format!("{}-{}", topic, broker.next_id("ce"));
    let data_json = std::str::from_utf8(value)
        .ok()
        .and_then(|s| json::parse(s).ok());
    Event {
        specversion: "1.0".into(),
        id,
        source: format!("/lumenmq/{topic}"),
        ty: format!("lumenmq.{topic}.produced"),
        dataschema: String::new(),
        datacontenttype: if data_json.is_some() {
            "application/json".into()
        } else {
            "application/octet-stream".into()
        },
        data: value.to_vec(),
        structured: !kafka,
    }
}

fn parse_structured(value: &[u8]) -> Option<Event> {
    let text = std::str::from_utf8(value).ok()?;
    let v = json::parse(text).ok()?;
    let spec = v.get("specversion")?.as_str()?.to_string();
    let data = match v.get("data") {
        Some(Json::Str(s)) => s.clone().into_bytes(),
        Some(other) => other.stringify().into_bytes(),
        None => v
            .get("data_base64")
            .and_then(Json::as_str)
            .map(|s| s.as_bytes().to_vec())
            .unwrap_or_default(),
    };
    Some(Event {
        specversion: spec,
        id: v.get("id").and_then(Json::as_str).unwrap_or("").into(),
        source: v.get("source").and_then(Json::as_str).unwrap_or("").into(),
        ty: v.get("type").and_then(Json::as_str).unwrap_or("").into(),
        dataschema: v
            .get("dataschema")
            .and_then(Json::as_str)
            .unwrap_or("")
            .into(),
        datacontenttype: v
            .get("datacontenttype")
            .and_then(Json::as_str)
            .unwrap_or("application/json")
            .into(),
        data,
        structured: true,
    })
}

fn parse_binary(value: &[u8], headers: &[(String, Vec<u8>)]) -> Option<Event> {
    let get = |name: &str| {
        headers.iter().find_map(|(k, v)| {
            let key = k
                .strip_prefix("ce-")
                .or_else(|| k.strip_prefix("ce_"))
                .unwrap_or(k);
            if key.eq_ignore_ascii_case(name) || k.eq_ignore_ascii_case(name) {
                String::from_utf8(v.clone()).ok()
            } else {
                None
            }
        })
    };
    let spec = get("specversion")?;
    Some(Event {
        specversion: spec,
        id: get("id").unwrap_or_default(),
        source: get("source").unwrap_or_default(),
        ty: get("type").unwrap_or_default(),
        dataschema: get("dataschema").unwrap_or_default(),
        datacontenttype: get("datacontenttype")
            .or_else(|| {
                headers.iter().find_map(|(k, v)| {
                    if k.eq_ignore_ascii_case("content-type") {
                        String::from_utf8(v.clone()).ok()
                    } else {
                        None
                    }
                })
            })
            .unwrap_or_else(|| "application/octet-stream".into()),
        data: value.to_vec(),
        structured: false,
    })
}

fn validate_required(ev: &Event) -> Result<(), String> {
    if ev.specversion != "1.0" && !ev.specversion.starts_with("1.0.") {
        return Err("cloudevents specversion must be 1.0".into());
    }
    if ev.id.is_empty() || ev.source.is_empty() || ev.ty.is_empty() {
        return Err("cloudevents requires id, source and type".into());
    }
    Ok(())
}

fn validate_schema(broker: &Broker, ev: &Event) -> Result<(), String> {
    let cfg = broker.live_cfg();
    if ev.dataschema.is_empty() {
        if cfg.schema_enforce {
            return Err("dataschema required".into());
        }
        if let Some((id, payload)) = schema::decode_confluent(&ev.data) {
            let reg = broker.schemas.lock().unwrap();
            let rec = reg.by_id.get(&id).ok_or("unknown schema id")?;
            schema::validate_avro(&rec.schema, payload)?;
        }
        return Ok(());
    }
    let reg = broker.schemas.lock().unwrap();
    let rec = reg
        .resolve(&ev.dataschema)
        .ok_or_else(|| format!("unknown dataschema {}", ev.dataschema))?;
    if ev.datacontenttype.contains("avro") || schema::decode_confluent(&ev.data).is_some() {
        let payload = schema::decode_confluent(&ev.data)
            .map(|(_, p)| p)
            .unwrap_or(ev.data.as_slice());
        schema::validate_avro(&rec.schema, payload)
    } else {
        let text = std::str::from_utf8(&ev.data).map_err(|_| "schema data is not utf-8")?;
        let data = json::parse(text)?;
        schema::validate_json(&rec.schema, &data)
    }
}

fn structured_bytes(ev: &Event) -> Vec<u8> {
    let data_field = if ev.datacontenttype.contains("json") {
        String::from_utf8_lossy(&ev.data).into_owned()
    } else {
        format!("\"{}\"", json_escape(&String::from_utf8_lossy(&ev.data)))
    };
    let schema = if ev.dataschema.is_empty() {
        String::new()
    } else {
        format!(",\"dataschema\":\"{}\"", json_escape(&ev.dataschema))
    };
    let trace = crate::otel::context("");
    format!(
        "{{\"specversion\":\"{}\",\"id\":\"{}\",\"source\":\"{}\",\"type\":\"{}\",\"datacontenttype\":\"{}\"{schema},\"traceparent\":\"{}\",\"data\":{data_field}}}",
        json_escape(&ev.specversion),
        json_escape(&ev.id),
        json_escape(&ev.source),
        json_escape(&ev.ty),
        json_escape(&ev.datacontenttype),
        json_escape(&trace.traceparent),
    )
    .into_bytes()
}

fn upsert_ce(headers: &mut Vec<(String, Vec<u8>)>, ev: &Event) {
    let pairs = [
        ("ce-specversion", ev.specversion.as_str()),
        ("ce-id", ev.id.as_str()),
        ("ce-source", ev.source.as_str()),
        ("ce-type", ev.ty.as_str()),
        ("ce-dataschema", ev.dataschema.as_str()),
        ("content-type", ev.datacontenttype.as_str()),
    ];
    for (k, v) in pairs {
        if v.is_empty() {
            continue;
        }
        if let Some(slot) = headers.iter_mut().find(|(name, _)| name == k) {
            slot.1 = v.as_bytes().to_vec();
        } else {
            headers.push((k.into(), v.as_bytes().to_vec()));
        }
    }
    if !headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("traceparent") || k == "ce-traceparent")
    {
        let ctx = crate::otel::context("");
        headers.push(("traceparent".into(), ctx.traceparent.into_bytes()));
    }
}
