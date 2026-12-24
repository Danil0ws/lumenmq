use crate::broker::{Broker, SnsSub, SqsMessage, SqsQueue};
use crate::obs::log;
use crate::sigv4::{verify, SigV4Request};
use crate::util::*;
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}
impl HttpRequest {
    pub fn header(&self, n: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(n))
            .map(|(_, v)| v.as_str())
    }
}

pub fn read_http<R: Read>(r: &mut R) -> io::Result<Option<HttpRequest>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let header_end = loop {
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break p + 4;
        }
        if buf.len() > 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "headers too large",
            ));
        }
        let n = r.read(&mut chunk)?;
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = head.lines();
    let first = lines.next().unwrap_or("");
    let parts: Vec<&str> = first.split_whitespace().collect();
    if parts.len() < 2 {
        return Ok(None);
    }
    let (method, target) = (parts[0].to_string(), parts[1].to_string());
    let (path, query) = match target.find('?') {
        Some(i) => (target[..i].to_string(), target[i + 1..].to_string()),
        None => (target, String::new()),
    };
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some(c) = line.find(':') {
            let (k, v) = (
                line[..c].trim().to_string(),
                line[c + 1..].trim().to_string(),
            );
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.parse().unwrap_or(0);
            }
            headers.push((k, v));
        }
    }
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = r.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    Ok(Some(HttpRequest {
        method,
        path,
        query,
        headers,
        body,
    }))
}
pub fn write_http<W: Write>(
    w: &mut W,
    status: u16,
    content_type: &str,
    body: &str,
    https: bool,
) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let hsts = if https {
        "Strict-Transport-Security: max-age=31536000\r\n"
    } else {
        ""
    };
    write!(w, "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nX-Content-Type-Options: nosniff\r\nX-Frame-Options: DENY\r\nCache-Control: no-store\r\n{hsts}Connection: close\r\n\r\n{body}", body.len())?;
    w.flush()
}

fn queue_arn(region: &str, name: &str) -> String {
    format!("arn:aws:sqs:{region}:000000000000:{name}")
}
fn topic_arn(region: &str, name: &str) -> String {
    format!("arn:aws:sns:{region}:000000000000:{name}")
}
fn name_from_arn(arn: &str) -> String {
    if arn.contains('/') {
        return arn.rsplit('/').next().unwrap_or(arn).to_string();
    }
    arn.rsplit(':').next().unwrap_or(arn).to_string()
}
fn md5_body(s: &str) -> String {
    crate::util::md5_hex(s.as_bytes())
}
fn queue_url(https: bool, host: &str, name: &str) -> String {
    format!(
        "{}://{host}/000000000000/{name}",
        if https { "https" } else { "http" }
    )
}

fn admin_unauthorized(broker: &Arc<Broker>, req: &HttpRequest) -> bool {
    let token = broker.live_cfg().admin_token;
    !token.is_empty() && req.header("x-admin-token") != Some(token.as_str())
}
pub fn handle_admin(broker: &Arc<Broker>, req: &HttpRequest) -> (u16, &'static str, String) {
    match req.path.as_str() {
        "/healthz" => {
            if broker.shutting_down.load(Ordering::SeqCst) {
                (503, "text/plain", "shutting down\n".into())
            } else {
                (200, "text/plain", "ok\n".into())
            }
        }
        "/readyz" => {
            if broker.is_ready() {
                (200, "text/plain", "ready\n".into())
            } else {
                (503, "text/plain", "not ready\n".into())
            }
        }
        "/metrics" => {
            if admin_unauthorized(broker, req) {
                return (401, "text/plain", "unauthorized\n".into());
            }
            let topics = broker.topic_names();
            let parts: usize = topics
                .iter()
                .map(|t| broker.partitions_of(t) as usize)
                .sum();
            let groups = broker.groups.lock().unwrap().len();
            (
                200,
                "text/plain; version=0.0.4",
                broker.metrics.render(
                    topics.len(),
                    parts,
                    groups,
                    broker.disk_used(),
                    &broker.lag(),
                ),
            )
        }
        "/debug/vars" => {
            if admin_unauthorized(broker, req) {
                return (
                    401,
                    "application/json",
                    "{\"error\":\"unauthorized\"}".into(),
                );
            }
            (
                200,
                "application/json",
                format!(
                    "{{\"topics\":{:?},\"disk_used_bytes\":{},\"queues\":{},\"subscriptions\":{}}}",
                    broker.topic_names(),
                    broker.disk_used(),
                    broker.queues.lock().unwrap().len(),
                    broker.subs.lock().unwrap().len()
                ),
            )
        }
        "/debug/threads" => {
            if admin_unauthorized(broker, req) {
                return (401, "text/plain", "unauthorized\n".into());
            }
            (
                200,
                "text/plain",
                format!(
                    "main + acceptors + max_connections={} + flush + gc (blocking threads, no async)\n",
                    broker.live_cfg().max_connections
                ),
            )
        }
        _ => (404, "text/plain", "not found\n".into()),
    }
}

pub fn handle_aws(
    broker: &Arc<Broker>,
    req: &HttpRequest,
    auth: &str,
    host: &str,
    https: bool,
) -> (u16, &'static str, String) {
    let out = handle_aws_inner(broker, req, auth, host, https);
    broker.save_sqs();
    broker.add_span("aws", "");
    out
}
fn handle_aws_inner(
    broker: &Arc<Broker>,
    req: &HttpRequest,
    auth: &str,
    host: &str,
    https: bool,
) -> (u16, &'static str, String) {
    let trace = trace_id_from(req.header("traceparent"));
    if auth == "sigv4" {
        let now = now_ms() / 1000;
        if let Err(e) = verify(
            &SigV4Request {
                method: &req.method,
                path: &req.path,
                query: &req.query,
                headers: &req.headers,
                body: &req.body,
            },
            &broker.live_cfg().access_keys,
            now,
        ) {
            broker.metrics.sigv4_errors.fetch_add(1, Ordering::Relaxed);
            log("warn", "sigv4", &format!("rejected: {e}"), &trace);
            return (403, "text/xml", format!("<ErrorResponse><Error><Code>SignatureDoesNotMatch</Code><Message>{}</Message></Error></ErrorResponse>", xml_escape(&e)));
        }
    }
    let body_str = String::from_utf8_lossy(&req.body).into_owned();
    let is_json = req
        .header("content-type")
        .map(|c| c.contains("json") || c.contains("x-amz-json"))
        .unwrap_or(false)
        || body_str.trim_start().starts_with('{');
    // Normalize params from Query protocol, JSON protocol, and query string.
    let mut params: Vec<(String, String)> = parse_form(req.query.as_bytes());
    if is_json {
        for key in [
            "QueueName",
            "QueueUrl",
            "MessageBody",
            "ReceiptHandle",
            "TopicArn",
            "TargetArn",
            "Message",
            "Subject",
            "Protocol",
            "Endpoint",
            "SubscriptionArn",
            "MessageGroupId",
            "MessageDeduplicationId",
            "AttributeName",
            "AttributeValue",
        ] {
            if let Some(v) = json_str(&body_str, key) {
                params.push((key.into(), v));
            }
        }
        for key in [
            "DelaySeconds",
            "VisibilityTimeout",
            "WaitTimeSeconds",
            "MaxNumberOfMessages",
        ] {
            if let Some(v) = json_num(&body_str, key) {
                params.push((key.into(), v.to_string()));
            }
        }
        if let Some(target) = req.header("x-amz-target") {
            let action = target.rsplit('.').next().unwrap_or("");
            params.push(("Action".into(), action.to_string()));
        }
    } else {
        params.extend(parse_form(&req.body));
    }
    if is_json {
        // SQS JSON protocol: Entries:[{Id,MessageBody,...}] / Delete entries
        let mut rest = body_str.as_str();
        let mut i = 1;
        while let Some(pos) = rest.find("\"MessageBody\"") {
            let seg = &rest[..pos];
            let id = seg
                .rfind("\"Id\"")
                .and_then(|p| json_str(&seg[p..], "Id"))
                .unwrap_or_else(|| i.to_string());
            if let Some(body) = json_str(&rest[pos..], "MessageBody") {
                params.push((format!("SendMessageBatchRequestEntry.{i}.Id"), id));
                params.push((
                    format!("SendMessageBatchRequestEntry.{i}.MessageBody"),
                    body,
                ));
            }
            rest = &rest[pos + 13..];
            i += 1;
        }
        let mut rest = body_str.as_str();
        let mut i = 1;
        while let Some(pos) = rest.find("\"ReceiptHandle\"") {
            let seg = &rest[..pos];
            if seg.contains("\"Entries\"") {
                let id = seg
                    .rfind("\"Id\"")
                    .and_then(|p| json_str(&seg[p..], "Id"))
                    .unwrap_or_else(|| i.to_string());
                if let Some(rh) = json_str(&rest[pos..], "ReceiptHandle") {
                    params.push((format!("DeleteMessageBatchRequestEntry.{i}.Id"), id));
                    params.push((
                        format!("DeleteMessageBatchRequestEntry.{i}.ReceiptHandle"),
                        rh,
                    ));
                    i += 1;
                }
            }
            rest = &rest[pos + 15..];
        }
    }
    let action = get(&params, "Action").unwrap_or("").to_string();
    log("debug", "aws", &format!("action={action}"), &trace);
    let region = broker.cfg.region.clone();
    let p = |k: &str| get(&params, k).unwrap_or("").to_string();
    let queue_name = |params: &[(String, String)]| -> String {
        let url = get(params, "QueueUrl").unwrap_or("");
        if !url.is_empty() {
            return url.rsplit('/').next().unwrap_or(url).to_string();
        }
        get(params, "QueueName").unwrap_or("").to_string()
    };
    let sns_action = matches!(
        action.as_str(),
        "CreateTopic"
            | "DeleteTopic"
            | "ListTopics"
            | "Publish"
            | "Subscribe"
            | "Unsubscribe"
            | "ListSubscriptions"
            | "ListSubscriptionsByTopic"
            | "ConfirmSubscription"
            | "SetSubscriptionAttributes"
            | "GetSubscriptionAttributes"
    );
    let xml = |inner: String| {
        let ns = if sns_action {
            "http://sns.amazonaws.com/doc/2010-03-31/"
        } else {
            "http://queue.amazonaws.com/doc/2012-11-05/"
        };
        (200, "text/xml", format!("<?xml version=\"1.0\"?><{action}Response xmlns=\"{ns}\"><{action}Result>{inner}</{action}Result><ResponseMetadata><RequestId>{}</RequestId></ResponseMetadata></{action}Response>", broker.next_id("req")))
    };
    match action.as_str() {
        // ---------- SQS ----------
        "CreateQueue" => {
            let name = p("QueueName");
            if name.is_empty() {
                return (
                    400,
                    "text/xml",
                    "<Error><Code>MissingParameter</Code></Error>".into(),
                );
            }
            let fifo = name.ends_with(".fifo");
            broker
                .queues
                .lock()
                .unwrap()
                .entry(name.clone())
                .or_insert_with(|| SqsQueue {
                    name: name.clone(),
                    fifo,
                    visibility_secs: 30,
                    delay_secs: 0,
                    dlq: String::new(),
                    max_receive: 0,
                    messages: VecDeque::new(),
                    dedup: HashMap::new(),
                    attrs: HashMap::new(),
                });
            let _ = broker.create_topic(&format!("sqs-{name}"), if fifo { 1 } else { 4 });
            if is_json {
                (
                    200,
                    "application/x-amz-json-1.0",
                    format!("{{\"QueueUrl\":\"{}\"}}", queue_url(https, host, &name)),
                )
            } else {
                xml(format!(
                    "<QueueUrl>{}</QueueUrl>",
                    queue_url(https, host, &name)
                ))
            }
        }
        "DeleteQueue" => {
            broker.queues.lock().unwrap().remove(&queue_name(&params));
            xml(String::new())
        }
        "GetQueueUrl" => {
            let name = p("QueueName");
            if is_json {
                (
                    200,
                    "application/x-amz-json-1.0",
                    format!("{{\"QueueUrl\":\"{}\"}}", queue_url(https, host, &name)),
                )
            } else {
                xml(format!(
                    "<QueueUrl>{}</QueueUrl>",
                    queue_url(https, host, &name)
                ))
            }
        }
        "ListQueues" => {
            let names: Vec<String> = broker.queues.lock().unwrap().keys().cloned().collect();
            if is_json {
                (
                    200,
                    "application/x-amz-json-1.0",
                    format!(
                        "{{\"QueueUrls\":[{}]}}",
                        names
                            .iter()
                            .map(|n| format!("\"{}\"", queue_url(https, host, n)))
                            .collect::<Vec<_>>()
                            .join(",")
                    ),
                )
            } else {
                xml(names
                    .iter()
                    .map(|n| format!("<QueueUrl>{}</QueueUrl>", queue_url(https, host, n)))
                    .collect())
            }
        }
        "SendMessage" => {
            let name = queue_name(&params);
            let body = p("MessageBody");
            let (id, md5) = sqs_send(
                broker,
                &name,
                body,
                p("MessageGroupId"),
                p("MessageDeduplicationId"),
                p("DelaySeconds").parse().unwrap_or(0),
            );
            if is_json {
                (
                    200,
                    "application/x-amz-json-1.0",
                    format!("{{\"MessageId\":\"{id}\",\"MD5OfMessageBody\":\"{md5}\"}}"),
                )
            } else {
                xml(format!(
                    "<MD5OfMessageBody>{md5}</MD5OfMessageBody><MessageId>{id}</MessageId>"
                ))
            }
        }
        "SendMessageBatch" => {
            let name = queue_name(&params);
            let mut entries = String::new();
            let mut batch_json: Vec<(String, String, String)> = Vec::new();
            let mut i = 1;
            loop {
                let body = p(&format!("SendMessageBatchRequestEntry.{i}.MessageBody"));
                if body.is_empty() {
                    break;
                }
                let entry_id = p(&format!("SendMessageBatchRequestEntry.{i}.Id"));
                let (id, md5) = sqs_send(
                    broker,
                    &name,
                    body,
                    p(&format!("SendMessageBatchRequestEntry.{i}.MessageGroupId")),
                    String::new(),
                    0,
                );
                batch_json.push((entry_id.clone(), id.clone(), md5.clone()));
                entries += &format!("<SendMessageBatchResultEntry><Id>{entry_id}</Id><MessageId>{id}</MessageId><MD5OfMessageBody>{md5}</MD5OfMessageBody></SendMessageBatchResultEntry>");
                i += 1;
            }
            if is_json {
                let items: Vec<String> = batch_json.iter().map(|(id, mid, md5)| format!("{{\"Id\":\"{id}\",\"MessageId\":\"{mid}\",\"MD5OfMessageBody\":\"{md5}\"}}")).collect();
                (
                    200,
                    "application/x-amz-json-1.0",
                    format!("{{\"Successful\":[{}],\"Failed\":[]}}", items.join(",")),
                )
            } else {
                xml(entries)
            }
        }
        "ReceiveMessage" => {
            let name = queue_name(&params);
            let max: usize = p("MaxNumberOfMessages").parse().unwrap_or(1).clamp(1, 10);
            let wait: i64 = p("WaitTimeSeconds").parse().unwrap_or(0).clamp(0, 20);
            let vis: Option<i64> = p("VisibilityTimeout").parse().ok();
            let deadline = now_ms() + wait * 1000;
            let msgs = loop {
                let m = sqs_receive(broker, &name, max, vis);
                if !m.is_empty() || now_ms() >= deadline {
                    break m;
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            };
            if is_json {
                let items: Vec<String> = msgs.iter().map(|m| format!("{{\"MessageId\":\"{}\",\"ReceiptHandle\":\"{}\",\"MD5OfBody\":\"{}\",\"Body\":\"{}\"}}", m.id, m.receipt, md5_body(&m.body), json_escape(&m.body))).collect();
                (
                    200,
                    "application/x-amz-json-1.0",
                    format!("{{\"Messages\":[{}]}}", items.join(",")),
                )
            } else {
                xml(msgs.iter().map(|m| format!("<Message><MessageId>{}</MessageId><ReceiptHandle>{}</ReceiptHandle><MD5OfBody>{}</MD5OfBody><Body>{}</Body></Message>", m.id, m.receipt, md5_body(&m.body), xml_escape(&m.body))).collect())
            }
        }
        "DeleteMessage" => {
            sqs_delete(broker, &queue_name(&params), &p("ReceiptHandle"));
            xml(String::new())
        }
        "DeleteMessageBatch" => {
            let name = queue_name(&params);
            let mut i = 1;
            let mut out = String::new();
            loop {
                let rh = p(&format!("DeleteMessageBatchRequestEntry.{i}.ReceiptHandle"));
                if rh.is_empty() {
                    break;
                }
                sqs_delete(broker, &name, &rh);
                out += &format!(
                    "<DeleteMessageBatchResultEntry><Id>{}</Id></DeleteMessageBatchResultEntry>",
                    p(&format!("DeleteMessageBatchRequestEntry.{i}.Id"))
                );
                i += 1;
            }
            xml(out)
        }
        "ChangeMessageVisibility" => {
            sqs_change_visibility(
                broker,
                &queue_name(&params),
                &p("ReceiptHandle"),
                p("VisibilityTimeout").parse().unwrap_or(30),
            );
            xml(String::new())
        }
        "ChangeMessageVisibilityBatch" => {
            let name = queue_name(&params);
            let mut i = 1;
            loop {
                let rh = p(&format!(
                    "ChangeMessageVisibilityBatchRequestEntry.{i}.ReceiptHandle"
                ));
                if rh.is_empty() {
                    break;
                }
                sqs_change_visibility(
                    broker,
                    &name,
                    &rh,
                    p(&format!(
                        "ChangeMessageVisibilityBatchRequestEntry.{i}.VisibilityTimeout"
                    ))
                    .parse()
                    .unwrap_or(30),
                );
                i += 1;
            }
            xml(String::new())
        }
        "GetQueueAttributes" => {
            let name = queue_name(&params);
            let queues = broker.queues.lock().unwrap();
            let (count, vis) = queues
                .get(&name)
                .map(|q| (q.messages.len(), q.visibility_secs))
                .unwrap_or((0, 30));
            xml(format!("<Attribute><Name>QueueArn</Name><Value>{}</Value></Attribute><Attribute><Name>ApproximateNumberOfMessages</Name><Value>{count}</Value></Attribute><Attribute><Name>VisibilityTimeout</Name><Value>{vis}</Value></Attribute>", queue_arn(&region, &name)))
        }
        "SetQueueAttributes" => {
            let name = queue_name(&params);
            let mut queues = broker.queues.lock().unwrap();
            if let Some(q) = queues.get_mut(&name) {
                let mut i = 1;
                loop {
                    let an = p(&format!("Attribute.{i}.Name"));
                    if an.is_empty() {
                        break;
                    }
                    let av = p(&format!("Attribute.{i}.Value"));
                    match an.as_str() {
                        "VisibilityTimeout" => q.visibility_secs = av.parse().unwrap_or(30),
                        "DelaySeconds" => q.delay_secs = av.parse().unwrap_or(0),
                        "RedrivePolicy" => {
                            q.max_receive = json_num(&av, "maxReceiveCount").unwrap_or(0) as u32;
                            if let Some(d) = json_str(&av, "deadLetterTargetArn") {
                                q.dlq = name_from_arn(&d);
                            }
                        }
                        _ => {
                            q.attrs.insert(an, av);
                        }
                    }
                    i += 1;
                }
            }
            xml(String::new())
        }
        "PurgeQueue" => {
            if let Some(q) = broker.queues.lock().unwrap().get_mut(&queue_name(&params)) {
                q.messages.clear();
            }
            xml(String::new())
        }
        // ---------- SNS ----------
        "CreateTopic" => {
            let name = p("Name");
            let _ = broker.create_topic(&format!("sns-{name}"), 1);
            if is_json {
                (
                    200,
                    "application/x-amz-json-1.0",
                    format!("{{\"TopicArn\":\"{}\"}}", topic_arn(&region, &name)),
                )
            } else {
                xml(format!(
                    "<TopicArn>{}</TopicArn>",
                    topic_arn(&region, &name)
                ))
            }
        }
        "DeleteTopic" => {
            let name = name_from_arn(&p("TopicArn"));
            broker.delete_topic(&format!("sns-{name}"));
            broker.subs.lock().unwrap().retain(|s| s.topic != name);
            broker.save_sns();
            xml(String::new())
        }
        "ListTopics" => {
            let names: Vec<String> = broker
                .topic_names()
                .iter()
                .filter_map(|t| t.strip_prefix("sns-").map(|s| s.to_string()))
                .collect();
            xml(format!(
                "<Topics>{}</Topics>",
                names
                    .iter()
                    .map(|n| format!(
                        "<member><TopicArn>{}</TopicArn></member>",
                        topic_arn(&region, n)
                    ))
                    .collect::<String>()
            ))
        }
        "Publish" => {
            let arn = if !p("TopicArn").is_empty() {
                p("TopicArn")
            } else {
                p("TargetArn")
            };
            let name = name_from_arn(&arn);
            let message = p("Message");
            let subject = p("Subject");
            let id = broker.next_id("msg");
            let _ = broker.produce(
                &format!("sns-{name}"),
                0,
                Vec::new(),
                message.clone().into_bytes(),
                vec![("subject".into(), subject.clone().into_bytes())],
            );
            sns_fanout(broker, &name, &message, &subject, &id);
            if is_json {
                (
                    200,
                    "application/x-amz-json-1.0",
                    format!("{{\"MessageId\":\"{id}\"}}"),
                )
            } else {
                xml(format!("<MessageId>{id}</MessageId>"))
            }
        }
        "Subscribe" => {
            let name = name_from_arn(&p("TopicArn"));
            let protocol = p("Protocol");
            let endpoint = p("Endpoint");
            let arn = format!("{}:{}", topic_arn(&region, &name), broker.next_id("sub"));
            let confirmed = protocol != "http" && protocol != "https";
            broker.subs.lock().unwrap().push(SnsSub {
                arn: arn.clone(),
                topic: name.clone(),
                protocol: protocol.clone(),
                endpoint: endpoint.clone(),
                confirmed,
            });
            broker.save_sns();
            if !confirmed {
                let b = broker.clone();
                let (ep, a, t) = (endpoint.clone(), arn.clone(), name.clone());
                std::thread::spawn(move || confirm_subscription(&b, &ep, &a, &t));
            }
            xml(format!(
                "<SubscriptionArn>{}</SubscriptionArn>",
                if confirmed {
                    arn
                } else {
                    "pending confirmation".into()
                }
            ))
        }
        "ConfirmSubscription" => {
            let token = p("Token");
            let mut subs = broker.subs.lock().unwrap();
            if let Some(s) = subs.iter_mut().find(|s| s.arn == token) {
                s.confirmed = true;
                let arn = s.arn.clone();
                drop(subs);
                broker.save_sns();
                xml(format!("<SubscriptionArn>{arn}</SubscriptionArn>"))
            } else {
                (
                    404,
                    "text/xml",
                    "<Error><Code>NotFound</Code></Error>".into(),
                )
            }
        }
        "Unsubscribe" => {
            let arn = p("SubscriptionArn");
            broker.subs.lock().unwrap().retain(|s| s.arn != arn);
            broker.save_sns();
            xml(String::new())
        }
        "ListSubscriptions" | "ListSubscriptionsByTopic" => {
            let subs = broker.subs.lock().unwrap();
            xml(format!("<Subscriptions>{}</Subscriptions>", subs.iter().map(|s| format!("<member><SubscriptionArn>{}</SubscriptionArn><Protocol>{}</Protocol><Endpoint>{}</Endpoint><TopicArn>{}</TopicArn></member>", s.arn, s.protocol, xml_escape(&s.endpoint), topic_arn(&region, &s.topic))).collect::<String>()))
        }
        "SetSubscriptionAttributes" | "GetSubscriptionAttributes" => xml(String::new()),
        "" => (
            400,
            "text/xml",
            "<Error><Code>MissingAction</Code><Message>Action parameter required</Message></Error>"
                .into(),
        ),
        other => (
            400,
            "text/xml",
            format!(
                "<Error><Code>InvalidAction</Code><Message>unsupported action {}</Message></Error>",
                xml_escape(other)
            ),
        ),
    }
}

fn sqs_send(
    broker: &Arc<Broker>,
    queue: &str,
    body: String,
    group: String,
    dedup_id: String,
    delay_secs: i64,
) -> (String, String) {
    let id = broker.next_id("sqs");
    let md5 = md5_body(&body);
    let _ = broker.produce(
        &format!("sqs-{queue}"),
        if group.is_empty() {
            -1
        } else {
            (fnv1a(group.as_bytes()) % 4) as i32
        },
        group.clone().into_bytes(),
        body.clone().into_bytes(),
        vec![],
    );
    let mut queues = broker.queues.lock().unwrap();
    let q = queues.entry(queue.to_string()).or_insert_with(|| SqsQueue {
        name: queue.into(),
        fifo: queue.ends_with(".fifo"),
        visibility_secs: 30,
        delay_secs: 0,
        dlq: String::new(),
        max_receive: 0,
        messages: VecDeque::new(),
        dedup: HashMap::new(),
        attrs: HashMap::new(),
    });
    if q.fifo && !dedup_id.is_empty() {
        let now = now_ms();
        if q.dedup
            .get(&dedup_id)
            .map(|&t| now - t < 300_000)
            .unwrap_or(false)
        {
            return (id, md5);
        }
        q.dedup.insert(dedup_id, now);
    }
    let delay = if delay_secs > 0 {
        delay_secs
    } else {
        q.delay_secs
    };
    q.messages.push_back(SqsMessage {
        id: id.clone(),
        body,
        receipt: String::new(),
        visible_at: now_ms() + delay * 1000,
        receive_count: 0,
        group,
        attrs: vec![],
    });
    (id, md5)
}
fn sqs_receive(
    broker: &Arc<Broker>,
    queue: &str,
    max: usize,
    visibility: Option<i64>,
) -> Vec<SqsMessage> {
    let now = now_ms();
    let mut out = Vec::new();
    let mut dlq_moves: Vec<(String, SqsMessage)> = Vec::new();
    {
        let mut queues = broker.queues.lock().unwrap();
        let Some(q) = queues.get_mut(queue) else {
            return out;
        };
        let vis = visibility.unwrap_or(q.visibility_secs);
        let mut blocked_groups: std::collections::HashSet<String> = Default::default();
        for m in q.messages.iter_mut() {
            if out.len() >= max {
                break;
            }
            if m.visible_at > now {
                if q.fifo && !m.group.is_empty() {
                    blocked_groups.insert(m.group.clone());
                }
                continue;
            }
            if q.fifo && !m.group.is_empty() && blocked_groups.contains(&m.group) {
                continue;
            }
            if q.max_receive > 0 && m.receive_count >= q.max_receive && !q.dlq.is_empty() {
                dlq_moves.push((q.dlq.clone(), m.clone()));
                m.visible_at = i64::MAX;
                continue;
            }
            m.receive_count += 1;
            m.receipt = broker.next_id("receipt");
            m.visible_at = now + vis * 1000;
            if q.fifo && !m.group.is_empty() {
                blocked_groups.insert(m.group.clone());
            }
            out.push(m.clone());
        }
        q.messages.retain(|m| m.visible_at != i64::MAX);
    }
    for (dlq, m) in dlq_moves {
        broker.metrics.dlq_messages.fetch_add(1, Ordering::Relaxed);
        sqs_send(broker, &dlq, m.body, m.group, String::new(), 0);
    }
    out
}
fn sqs_delete(broker: &Arc<Broker>, queue: &str, receipt: &str) {
    if let Some(q) = broker.queues.lock().unwrap().get_mut(queue) {
        q.messages.retain(|m| m.receipt != receipt);
    }
}
fn sqs_change_visibility(broker: &Arc<Broker>, queue: &str, receipt: &str, secs: i64) {
    if let Some(q) = broker.queues.lock().unwrap().get_mut(queue) {
        for m in q.messages.iter_mut() {
            if m.receipt == receipt {
                m.visible_at = now_ms() + secs * 1000;
            }
        }
    }
}

fn confirm_subscription(broker: &Arc<Broker>, endpoint: &str, arn: &str, topic: &str) {
    let payload = format!("{{\"Type\":\"SubscriptionConfirmation\",\"MessageId\":\"{}\",\"Token\":\"{arn}\",\"TopicArn\":\"{}\",\"Message\":\"You have chosen to subscribe to the topic {}\",\"SubscribeURL\":\"http://localhost/?Action=ConfirmSubscription&Token={arn}\"}}", broker.next_id("confirm"), topic_arn(&broker.cfg.region, topic), topic);
    for attempt in 0..20 {
        match crate::tls::http_post(endpoint, "text/plain; charset=UTF-8", payload.as_bytes()) {
            Ok(code) if (200..300).contains(&code) => return,
            _ => std::thread::sleep(std::time::Duration::from_millis(
                (100u64 << attempt.min(6)).min(5000),
            )),
        }
    }
}
fn sns_fanout(broker: &Arc<Broker>, topic: &str, message: &str, subject: &str, msg_id: &str) {
    let subs: Vec<SnsSub> = broker
        .subs
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.topic == topic && s.confirmed)
        .cloned()
        .collect();
    for s in subs {
        match s.protocol.as_str() {
            "sqs" => {
                let q = name_from_arn(&s.endpoint);
                sqs_send(
                    broker,
                    &q,
                    message.to_string(),
                    String::new(),
                    String::new(),
                    0,
                );
            }
            "email" | "email-json" => {
                if broker.cfg.smtp_host.is_empty() {
                    sqs_send(
                        broker,
                        &format!("sns-email-{}", s.topic),
                        message.to_string(),
                        String::new(),
                        String::new(),
                        0,
                    );
                } else {
                    let (host, port, from) = (
                        broker.cfg.smtp_host.clone(),
                        broker.cfg.smtp_port,
                        broker.cfg.smtp_from.clone(),
                    );
                    let (to, subj, body) =
                        (s.endpoint.clone(), subject.to_string(), message.to_string());
                    std::thread::spawn(move || {
                        let _ = smtp_send(&host, port, &from, &to, &subj, &body);
                    });
                }
            }
            "http" | "https" => {
                let payload = format!("{{\"Type\":\"Notification\",\"MessageId\":\"{msg_id}\",\"TopicArn\":\"{}\",\"Subject\":\"{}\",\"Message\":\"{}\"}}", topic_arn(&broker.cfg.region, topic), json_escape(subject), json_escape(message));
                let ep = s.endpoint.clone();
                std::thread::spawn(move || {
                    for attempt in 0..20 {
                        match crate::tls::http_post(
                            &ep,
                            "text/plain; charset=UTF-8",
                            payload.as_bytes(),
                        ) {
                            Ok(c) if (200..300).contains(&c) => break,
                            _ => std::thread::sleep(std::time::Duration::from_millis(
                                (100u64 << attempt.min(6)).min(5000),
                            )),
                        }
                    }
                });
            }
            _ => {}
        }
    }
}

/// Minimal SMTP client (plain, no TLS/auth): EHLO/MAIL/RCPT/DATA.
pub fn smtp_send(
    host: &str,
    port: u16,
    from: &str,
    to: &str,
    subject: &str,
    body: &str,
) -> io::Result<()> {
    use std::io::{BufRead, BufReader};
    let stream = std::net::TcpStream::connect((host, port))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut w = stream;
    fn expect(reader: &mut BufReader<std::net::TcpStream>, code: &str) -> io::Result<()> {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line.starts_with(code) {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("smtp: {line}"),
            ))
        }
    }
    let mut line = String::new();
    expect(&mut reader, "220")?;
    write!(w, "EHLO lumenmq\r\n")?;
    // consume multiline 250-...250
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        if line.starts_with("250 ") || line.is_empty() {
            break;
        }
    }
    write!(w, "MAIL FROM:<{from}>\r\n")?;
    expect(&mut reader, "250")?;
    write!(w, "RCPT TO:<{to}>\r\n")?;
    expect(&mut reader, "250")?;
    write!(w, "DATA\r\n")?;
    expect(&mut reader, "354")?;
    write!(w, "From: {from}\r\nTo: {to}\r\nSubject: {subject}\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n{}\r\n.\r\n", body.replace("\n.", "\n.."))?;
    expect(&mut reader, "250")?;
    write!(w, "QUIT\r\n")?;
    Ok(())
}
