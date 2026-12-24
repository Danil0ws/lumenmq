# LumenMQ

Broker de mensageria/streaming leve em Rust, binário único, **std puro** exceto
criptografia/TLS (`rustls`, `rustls-pemfile`, `webpki-roots`, `ring` — nunca
criptografia caseira). Licença MIT.

> **Honestidade de escopo (v0.2):** é um subconjunto funcional e testado, não
> um drop-in completo de Kafka/SQS/SNS. A tabela "Limites reais" abaixo diz
> exatamente o que funciona e o que não. Não use em produção sem ler.

## Rodar

```bash
cargo build --release            # full (TLS/mTLS/SigV4)
cargo build --release --no-default-features   # minimal (sem TLS)
./target/release/lumenmq --config config.toml
```

`config.toml` é o perfil local: bind em `127.0.0.1` e `auth = none`, para
desenvolvimento e testes. Homologação/staging usa `config.staging.toml`:
listeners Kafka/SQS/admin em `0.0.0.0`, `advertised_host` preenchido,
Kafka `auth = sasl` com `[sasl_users]`, SQS `auth = sigv4` com
`[access_keys]`, TLS ligado em Kafka e AWS. Troque os `CHANGE_ME_*` antes de
subir: o start recusa placeholder em senha, token ou secret. SASL com lista
de usuários vazia recusa o start. O protocolo nativo fica em `127.0.0.1`;
bind nativo fora de loopback com `auth = none` recusa o start.

Listeners simultâneos em `config.toml` (`[[listeners]]`): `lumen` (nativo),
`kafka`, `aws-http` (SQS+SNS), `http` (admin: `/healthz`, `/readyz`,
`/metrics`, `/debug/vars`, `/debug/threads`). Cada um com `tls = off|on|tls|mtls` e
`auth = none|mtls|sigv4|sasl`. `auth = "mtls"` exige certificado de cliente
do mesmo modo que `tls = "mtls"`. `advertise` no listener (ou `advertised_host`
global) define o host anunciado no Metadata Kafka e no `QueueUrl` SQS quando
o bind é `0.0.0.0`/`::`. Com TLS no listener AWS, o `QueueUrl` sai em
`https://`. Com `admin_token` preenchido, `/metrics` e `/debug/*` exigem o
header `X-Admin-Token`. Com `admin_token` vazio, o listener admin é forçado
para `127.0.0.1` e o start registra o aviso. `max_connections` limita
conexões simultâneas no accept. `flush_bytes` dispara o group-commit quando
os bytes sujos da partição atingem o limiar, além de `flush_interval_ms`.

### Docker

```bash
docker build -t lumenmq .
docker run --rm -p 9090:9090 -p 9093:9093 -p 8443:8443 \
  -v lumenmq-data:/var/lib/lumenmq \
  -v "$PWD/config.staging.toml:/etc/lumenmq/config.toml:ro" \
  -v "$PWD/tls:/etc/lumenmq/tls:ro" \
  lumenmq
```

A imagem não traz config nem credencial padrão. Sem o volume de
`/etc/lumenmq/config.toml` o processo recusa o start. Monte um config com
segredos reais (substitua os `CHANGE_ME_*` de `config.staging.toml`) e os
certificados em `/etc/lumenmq/tls`. `SIGTERM` faz flush do estado durável
antes de sair.

### systemd

```bash
sudo useradd --system --home /var/lib/lumenmq --shell /usr/sbin/nologin lumenmq
sudo install -m 755 target/release/lumenmq /usr/local/bin/lumenmq
sudo mkdir -p /etc/lumenmq /var/lib/lumenmq
sudo cp config.staging.toml /etc/lumenmq/config.toml
sudo chown -R lumenmq:lumenmq /var/lib/lumenmq
sudo cp packaging/lumenmq.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now lumenmq
sudo systemctl reload lumenmq    # SIGHUP
```

SIGHUP relê `sasl_users`, `access_keys`, `admin_token`, `advertised_host`,
`log_level` e, por listener, `auth`/`cert`/`key`/`advertise`. Bind, protocolo,
modo TLS, `data_dir` e inclusão/remoção de listener exigem restart; o valor
antigo permanece e o log avisa.

## O que funciona (testado)

- **Storage append-only**: segmentos com `fallocate(KEEP_SIZE)`, CRC32 por
  registro, truncamento no primeiro registro inválido no boot, índice esparso
  mmap'd (1 entrada/4 KiB), rotação de segmento, retenção por tempo/tamanho
  (GC), group-commit (flush thread) ou `fsync_on_produce`, backpressure por
  partição (`max_pending_bytes`), offsets de grupo persistidos com sync.
- **Protocolo nativo**: frames length-prefixed `CREATE/PRODUCE/FETCH/COMMIT/
  OFFSET/TOPICS/PING`.
- **Kafka (subset wire protocol, testado com kafka-python 3.0.13 real)**:
  ApiVersions v0–v4, Metadata v0–v9 (flexível), Produce v0–v9 (flexível),
  Fetch v0–v12 (flexível, long-poll), ListOffsets, OffsetCommit/Fetch,
  FindCoordinator, JoinGroup/SyncGroup/Heartbeat/LeaveGroup (range/roundrobin/
  sticky via assignor do cliente), CreateTopics/DeleteTopics,
  DescribeConfigs, DescribeGroups/ListGroups, **transações** (InitProducerId/
  AddPartitionsToTxn/AddOffsetsToTxn/EndTxn/TxnOffsetCommit, read_committed
  filtra abortadas, dedup idempotente por pid+sequence), **ACLs**
  Create/Describe/Delete persistidas, SaslHandshake/Authenticate **PLAIN +
  SCRAM-SHA-256** (ring). RecordBatch v2 + MessageSet v0/v1 decode.
  **Compressão gzip/snappy/lz4** descomprimida com codecs próprios std-puro
  (`src/codec.rs`); zstd rejeitado (ver limites).
- **SQS**: CreateQueue/DeleteQueue/GetQueueUrl/ListQueues, SendMessage(+Batch),
  ReceiveMessage (long-poll, VisibilityTimeout, redelivery), DeleteMessage
  (+Batch), ChangeMessageVisibility(+Batch), Get/SetQueueAttributes
  (RedrivePolicy → DLQ), PurgeQueue, FIFO (ordem por MessageGroupId, dedup
  5 min), DelaySeconds. Query protocol e JSON protocol.
- **SNS**: CreateTopic/DeleteTopic/ListTopics, Publish, Subscribe/
  Unsubscribe/ListSubscriptions, ConfirmSubscription; fanout para SQS e
  HTTP/HTTPS (retry exponencial até 20x), confirmação HTTP de subscription,
  **email via SMTP** (`smtp_host/smtp_port/smtp_from`, plain sem TLS/auth).
  SQS+SNS testados com **boto3 1.45.8 real** (SigV4). Estado de fila SQS
  (visibility/receipt/dedup/DLQ) **persistido** em `sqs.tsv` e restaurado no boot.
- **SigV4**: verificação completa (canonical request, HMAC chain via `ring`,
  janela ±15 min, comparação constant-time) no listener `auth = "sigv4"`.
- **TLS/mTLS** via rustls (TLS 1.2/1.3, ALPN, rejeição mTLS antes do parse),
  **SNI multi-cert** (`certs_dir/<hostname>/{server.cert,server.key,ocsp.der}`),
  **CRL** de cliente (`crl = "crl.pem"`, revogado é rejeitado no handshake),
  **OCSP stapling** via arquivo DER (`ocsp = "ocsp.der"`), SIGHUP recarrega
  auth/certs/log (bind e data_dir pedem restart),
  HTTPS de saída com webpki-roots.
- **Raft subset** (`raft_id` + `raft_peers`): eleição por termo/voto,
  heartbeat e replicação de produce do líder pros seguidores pelo protocolo
  nativo. Não é Raft completo (ver limites).
- **OTLP/HTTP**: `otlp_endpoint` exporta spans (produce/aws) em batch JSON.
- **sendfile**: comando nativo `FETCH_SENDFILE` entrega o range bruto do log
  via `sendfile(2)` zero-copy apenas em socket plain do protocolo nativo
  (fallback pread fora de socket plain; TLS e fetch Kafka não usam sendfile).
- **Observabilidade**: `/metrics` Prometheus (contadores atômicos, histogramas
  p50/p99, lag por grupo, disco), `/healthz` (liveness; 503 no shutdown),
  `/readyz` (503 se storage/listeners não estão prontos ou o processo está
  encerrando), logs JSON lines com `trace_id` (W3C `traceparent` aceito),
  headers de segurança HTTP.

## Números medidos (esta máquina, release)

```
produce: 50000 msgs (256B) em 0.506s = 98.902 msgs/s   (in-process, 1 partição)
fetch:   50000 msgs em 0.252s        = 198.039 msgs/s  (batch 100)
binário: 2.4 MB · RSS ocioso: ~3.3 MB
1k conexões ociosas: RSS 19–20 MB · fetch p50 0.16–0.19 ms · p99 0.29–0.46 ms (tests-real/bench_1k.py, 3 execuções)
```

Reproduzir: `cargo run --release --example bench`.

## Limites reais do subconjunto v0.2

| Item | Estado |
|---|---|
| Kafka transações | Subset funcional testado (commit/abort/read_committed); `AddOffsetsToTxn` é stub; sem markers no log, estado de txn em memória, sem fencing completo |
| producer_seq | Dedup idempotente por pid+sequence só em RAM; some no restart |
| Kafka Streams/ksqlDB | Runtime é biblioteca do cliente, não do broker; primitivas que ele usa (txn/sticky/ACL) existem, Streams em si não testado |
| Kafka ACLs | Create/Describe/Delete persistidas; **enforcement** de ACL nas operações não implementado |
| sticky assignor | Assignor sticky do cliente funciona (teste real); cooperative-sticky não é exercitado neste repositório |
| Kafka compressão | gzip/snappy/lz4 de entrada são descomprimidos; o fetch atual devolve RecordBatch descomprimido; **zstd não** — FSE/Huffman exigiria crate fora da lista permitida, erro claro |
| CreateTopics RF | `replication_factor` é lido e ignorado; Metadata anuncia RF=1 |
| Kafka SASL | PLAIN + SCRAM-SHA-256 (full); minimal só PLAIN. Com `auth = sasl` a autenticação é obrigatória depois do handshake; `[sasl_users]` vazio não abre o broker |
| Kafka versões flexíveis | ApiVersions v4, Metadata v9, Produce v9, Fetch v12, SaslAuthenticate v2; demais APIs capadas na última não-flexível |
| Cliente Kafka real | **kafka-python 3.0.13 testado** (admin/produce/consume/commit/compressão/SCRAM/txn/ACL/sticky); librdkafka/Java não testados |
| SQS/SNS boto3 real | **boto3 1.45.8 testado** (SQS JSON+batch, SNS fanout SQS/email, SigV4 ok/403) |
| SNS email | SMTP plain (sem TLS/auth); sem SMTP configurado enfileira em tópico interno |
| SQS estado de fila | Persistido (`sqs.tsv`, restart testado); escrita síncrona por request, sem WAL |
| Raft/replicação | Subset: eleição+heartbeat+replicação de produce; sem log-matching/truncamento de conflito, membership ou snapshot |
| OTLP export | OTLP/HTTP JSON (spans produce/aws); sem gRPC, sem amostragem |
| sendfile zero-copy | `FETCH_SENDFILE` nativo só em socket plain; fetch Kafka continua via buffer (framing) |
| Orçamentos RAM/CPU | RSS ocioso ~3.3 MB; 1k conexões RSS 19–20 MB, fetch p99 0.29–0.46 ms medidos |
| SNI/CRL/OCSP | SNI multi-cert e CRL testados com openssl; OCSP staple carregado de arquivo DER (resposta real do responder é responsabilidade do operador) |

## Testes

```bash
cargo test                        # unit + integração (41 testes: 32 do v0.2.0 + hardening)
cargo test --no-default-features  # minimal
cargo clippy --all-targets -- -D warnings
pip install kafka-python boto3 python-snappy lz4
python tests-real/test_real_clients.py  # kafka-python + boto3 reais
python tests-real/test_extras.py        # compressão/SCRAM/txn/ACL/sticky/SMTP/OTLP/Raft/sendfile/restart
python tests-real/test_tls.py           # SNI/mTLS/CRL/OCSP
python tests-real/test_homologacao.py   # staging/SASL/MD5/SIGHUP/SIGTERM
python tests-real/bench_1k.py           # 1k conexões, RSS, p50/p99
```

Cobertura: storage+recovery com cauda corrompida, protocolo nativo via TCP,
RecordBatch round-trip 1000 registros, APIs Kafka produce/fetch/metadata/grupo,
SQS visibility/delete, SNS→SQS fanout, métricas/health, SigV4
(válido/adulterado/janela), config parser, CRC32/CRC32C conhecidos.

## Validação v0.2 (clientes reais)

LumenMQ v0.2 validado com clientes reais

- kafka-python + boto3: 6/6; extras 9/9; TLS/SNI/mTLS/CRL 4/4; cargo test 32 testes no v0.2.0 (41 após o hardening); CI verde
- 1k conexões: RSS 19–20 MB, fetch p99 0,29–0,46 ms
- Implementados: transações subset, ACLs, sticky, gzip/snappy/lz4, SCRAM, versões flexíveis, SNS email, SQS persistente, Raft subset, OTLP, sendfile, SNI/CRL

Parcial honesto: zstd, Streams não testado, ACL sem enforcement, Raft sem snapshot/membership, librdkafka/Java não testados.

O p99 de 2,71 ms citado antes não se reproduziu nesta revalidação; os números acima são os medidos de novo em `tests-real/bench_1k.py`.

## Roadmap v0.3

Enforcement de ACL; markers de transação no log + estado durável; Raft com
log-matching; zstd (exige exceção de dependência); teste librdkafka/Java;
benchmark de rede produce/fetch; SMTP com TLS/auth.
