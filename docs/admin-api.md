# API admin e schema registry

Listener `protocol = "http"`. No `config.toml` local: `127.0.0.1:9090`.
No Compose: host `19090`.

Respostas HTTP incluem `X-Content-Type-Options: nosniff`,
`X-Frame-Options: DENY` e `Cache-Control: no-store`. Com TLS, também
`Strict-Transport-Security`. Cada request fecha a conexão
(`Connection: close`).

## Health

| Método | Caminho | Sucesso | Falha |
|---|---|---|---|
| GET | `/healthz` | 200 `ok` | 503 `shutting down` durante o encerramento |
| GET | `/readyz` | 200 `ready` | 503 `not ready` se o storage/listeners ainda não estão prontos ou o processo está encerrando |

Estes dois caminhos não exigem token.

## Métricas e debug

Exigem `X-Admin-Token` quando `admin_token` está preenchido. Sem token
válido: 401.

| Caminho | Corpo |
|---|---|
| `/metrics` | Prometheus text `0.0.4` |
| `/debug/vars` | JSON com `topics`, `disk_used_bytes`, `queues`, `subscriptions` |
| `/debug/threads` | Texto: `main + acceptors + max_connections=N + flush + gc` |

Métricas emitidas:

- `lumenmq_build_info{version, rustc="stable"}`
- `lumenmq_uptime_seconds`
- `lumenmq_topics_total`, `lumenmq_partitions_total`, `lumenmq_consumer_groups_total`
- `lumenmq_connections_active`, `lumenmq_connections_accepted_total`
- `lumenmq_produce_messages_total`, `lumenmq_produce_bytes_total`, `lumenmq_produce_errors_total`
- `lumenmq_fetch_messages_total`, `lumenmq_fetch_bytes_total`, `lumenmq_fetch_errors_total`
- `lumenmq_produce_latency_seconds{quantile="0.5"|"0.99"}`
- `lumenmq_fetch_latency_seconds{quantile="0.5"|"0.99"}`
- `lumenmq_disk_used_bytes`, `lumenmq_dlq_messages_total`
- `lumenmq_tls_handshake_errors_total`, `lumenmq_sigv4_errors_total`
- `lumenmq_group_lag_messages{group, topic}`

Os quantis saem de buckets fixos (1–5000 ms); não são histogramas
Prometheus clássicos.

## Schema registry

Todos os caminhos `/schemas` usam a mesma regra de `admin_token`.

| Método | Caminho | Resultado |
|---|---|---|
| GET | `/schemas` | `{"schemas":[...]}` com id, subject, version e o JSON do schema |
| GET | `/schemas/{subject}` | Última versão; inclui `dataschema` `lumenmq://schemas/ids/{id}` |
| GET | `/schemas/ids/{id}` | Schema pelo id numérico |
| POST | `/schemas/{subject}` | Corpo = JSON Avro do schema |
| POST | `/schemas` | JSON `{"subject":"...","schema":{...}}` |

Registro bem-sucedido: 200 com `id`, `subject`, `version`, `dataschema`.
Schema igual ao último do subject devolve o registro existente.
Schema inválido ou incompatível com `schema_compat`: 409. Subject vazio:
400. Id ou subject inexistente: 404. Método não suportado: 405.

Persistência: `data_dir/schemas.jsonl` (append).

O registry aceita um subconjunto Avro: primitivos `null`, `boolean`,
`int`, `long`, `float`, `double`, `bytes`, `string`; `record`, `array` e
uniões. Não implementa o protocolo HTTP do Confluent Schema Registry.

No produce, `dataschema` pode ser o URI `lumenmq://schemas/ids/{id}`, um
caminho cujo último segmento é o subject (sufixo `.avsc` opcional) ou o
próprio subject. Payload JSON é validado contra o schema. Payload Avro
Confluent (magic `0` + id de 4 bytes) também é aceito. Sem `dataschema`,
um payload Confluent ainda é validado pelo id; com `schema_enforce =
true`, `dataschema` passa a ser obrigatório.

## CloudEvents 1.0

Modos (`cloudevents`):

- `off` — grava o payload como chegou.
- `normalize` (padrão) — aceita JSON estruturado, modo binário (`ce-*`
  ou `ce_*`) ou payload cru. Payload cru vira evento com
  `source=/lumenmq/{topic}`, `type=lumenmq.{topic}.produced` e `id`
  gerado. JSON vira `datacontenttype=application/json`; o resto,
  `application/octet-stream`.
- `require` — recusa produce sem `specversion`, `type`, `source` e `id`.

`specversion` precisa ser `1.0` ou `1.0.*`. Kafka grava modo binário
(valor original + headers `ce-specversion`, `ce-id`, `ce-source`,
`ce-type`, `ce-dataschema` se houver, `content-type`, `traceparent`).
Protocolo nativo e o log interno SQS/SNS gravam JSON estruturado com
`traceparent`.

## OpenTelemetry

O tracer gera `traceparent` W3C (`00-{trace_id}-{span_id}-01`). Um
header `traceparent` de entrada é reaproveitado. Logs JSON em stderr
incluem `trace_id` quando o request traz o header.

Spans nomeados incluem `produce`, `fetch`, `aws` e `sqs.dlq`. Com
`otlp_endpoint` definido, uma thread envia a cada 5 s um POST
`application/json` no formato OTLP (`resourceSpans`,
`service.name=lumenmq`). Não há export gRPC nem amostragem.

O Compose do playground não define `otlp_endpoint`.
