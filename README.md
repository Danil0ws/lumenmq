# LumenMQ

Broker de mensageria/streaming leve em Rust, binário único, **std puro** exceto
criptografia/TLS (`rustls`, `rustls-pemfile`, `webpki-roots`, `ring` — nunca
criptografia caseira). Licença MIT.

> **Honestidade de escopo (v0.1):** é um subconjunto funcional e testado, não
> um drop-in completo de Kafka/SQS/SNS. A tabela "Limites reais" abaixo diz
> exatamente o que funciona e o que não. Não use em produção sem ler.

## Rodar

```bash
cargo build --release            # full (TLS/mTLS/SigV4)
cargo build --release --no-default-features   # minimal (sem TLS)
./target/release/lumenmq --config config.toml
```

Listeners simultâneos em `config.toml` (`[[listeners]]`): `lumen` (nativo),
`kafka`, `aws-http` (SQS+SNS), `http` (admin: `/healthz`, `/readyz`,
`/metrics`, `/debug/vars`). Cada um com `tls = off|tls|mtls` e
`auth = none|mtls|sigv4|sasl`.

## O que funciona (testado)

- **Storage append-only**: segmentos com `fallocate(KEEP_SIZE)`, CRC32 por
  registro, truncamento no primeiro registro inválido no boot, índice esparso
  mmap'd (1 entrada/4 KiB), rotação de segmento, retenção por tempo/tamanho
  (GC), group-commit (flush thread) ou `fsync_on_produce`, backpressure por
  partição (`max_pending_bytes`), offsets de grupo persistidos com sync.
- **Protocolo nativo**: frames length-prefixed `CREATE/PRODUCE/FETCH/COMMIT/
  OFFSET/TOPICS/PING`.
- **Kafka (subset wire protocol)**: ApiVersions v0–v3 (v3 flexível), Metadata
  v0–v8, Produce v0–v7, Fetch v0–v11 (long-poll), ListOffsets, OffsetCommit/
  Fetch, FindCoordinator, JoinGroup/SyncGroup/Heartbeat/LeaveGroup,
  CreateTopics/DeleteTopics, DescribeConfigs (leitura), SaslHandshake/
  Authenticate **PLAIN**. RecordBatch v2 encode/decode + MessageSet v0/v1
  decode. Versões anunciadas são as últimas não-flexíveis, então clientes
  reais negociam para baixo.
- **SQS**: CreateQueue/DeleteQueue/GetQueueUrl/ListQueues, SendMessage(+Batch),
  ReceiveMessage (long-poll, VisibilityTimeout, redelivery), DeleteMessage
  (+Batch), ChangeMessageVisibility(+Batch), Get/SetQueueAttributes
  (RedrivePolicy → DLQ), PurgeQueue, FIFO (ordem por MessageGroupId, dedup
  5 min), DelaySeconds. Query protocol e JSON protocol.
- **SNS**: CreateTopic/DeleteTopic/ListTopics, Publish, Subscribe/
  Unsubscribe/ListSubscriptions, ConfirmSubscription; fanout para SQS e
  HTTP/HTTPS (retry exponencial até 20x), confirmação HTTP de subscription.
- **SigV4**: verificação completa (canonical request, HMAC chain via `ring`,
  janela ±15 min, comparação constant-time) no listener `auth = "sigv4"`.
- **TLS/mTLS** via rustls (TLS 1.2/1.3, ALPN por protocolo, rejeição mTLS
  antes do parse), SIGHUP sinaliza reload (config de cert é relida a cada
  accept), HTTPS de saída com webpki-roots.
- **Observabilidade**: `/metrics` Prometheus (contadores atômicos, histogramas
  p50/p99, lag por grupo, disco), `/healthz`, `/readyz`, logs JSON lines com
  `trace_id` (W3C `traceparent` aceito), headers de segurança HTTP.

## Números medidos (esta máquina, release)

```
produce: 50000 msgs (256B) em 0.506s = 98.902 msgs/s   (in-process, 1 partição)
fetch:   50000 msgs em 0.252s        = 198.039 msgs/s  (batch 100)
binário: 2.4 MB · RSS ocioso: ~3.3 MB
```

Reproduzir: `cargo run --release --example bench`.

## Limites reais vs spec v2.0

| Item | Estado |
|---|---|
| Kafka transações/Streams/ksqlDB/ACLs/cooperative-sticky | Fora de escopo → `UNSUPPORTED_VERSION` |
| Kafka compressão ≠ NONE | Rejeitada com `UNSUPPORTED_COMPRESSION_TYPE` (76) |
| Kafka SASL SCRAM | Não implementado; só PLAIN (auth real via mTLS do listener) |
| Kafka versões flexíveis (Metadata v9+, Produce v9+…) | Não anunciadas; cliente negocia p/ não-flexível |
| Cliente Kafka real (librdkafka/kafka-python) | **Não testado** — testes usam nosso encoder/decoder |
| SQS/SNS com boto3 real | **Não testado** — testes HTTP próprios |
| SNS email | Enfileira em tópico interno; sem SMTP |
| SQS estado de fila (visibility/receipt) | Em memória; mensagens também vão pro log durável, mas estado de entrega não sobrevive a restart |
| Raft/replicação | Não (single-node) |
| OTLP export | Não implementado (trace_id em logs sim) |
| sendfile zero-copy no fetch | Wrapper existe; caminho atual é pread via buffer (fetch já >190k/s) |
| Orçamentos RAM/CPU da spec | RSS ocioso medido ~3.3 MB; 1k conexões e p99 sob carga não medidos |
| SNI multi-cert, CRL/OCSP | Não |

## Testes

```bash
cargo test                        # 9 testes (unit + integração)
cargo test --no-default-features  # minimal
cargo clippy --all-targets -- -D warnings
```

Cobertura: storage+recovery com cauda corrompida, protocolo nativo via TCP,
RecordBatch round-trip 1000 registros, APIs Kafka produce/fetch/metadata/grupo,
SQS visibility/delete, SNS→SQS fanout, métricas/health, SigV4
(válido/adulterado/janela), config parser, CRC32/CRC32C conhecidos.

## Roadmap v0.2

Teste com kafka-python + boto3 reais e correção do que quebrar; SCRAM-SHA-256;
estado SQS durável; OTLP/HTTP; benchmark de rede (não só in-process) e 1k
conexões; compressão gzip.
