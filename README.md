# LumenMQ

Broker de mensageria/streaming leve em Rust, binário único. Dependências:
criptografia/TLS (`rustls`, `rustls-pemfile`, `webpki-roots`, `ring`) e
`ruzstd` para descompressão zstd. Licença MIT.

> **Honestidade de escopo:** é um subconjunto funcional e testado, não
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
`/metrics`, `/debug/vars`, `/debug/threads`, `/schemas`). Cada um com `tls = off|on|tls|mtls` e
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

Imagens publicadas no GitHub Container Registry, na mesma branch do código:

```bash
docker pull ghcr.io/danil0ws/lumenmq:cursor-docker-compose-ci-246b
```

A tag da branch e a tag `sha-<commit>` apontam para o mesmo digest.
Em `main` a tag publicada é `latest`. Tags `v*` também são publicadas.

### Docker Compose de teste

Na branch `cursor/v0.3-release-246b`, versão `0.3.0`, tag Git `v0.3.0`:

```bash
docker compose pull
docker compose up -d
python3 deploy/compose/smoke.py
```

O playground fica em `http://127.0.0.1:18080`. Ele mostra a versão, a
branch, as tags da imagem, consulta `/healthz` e `/readyz`, e executa as
funções do broker: admin, protocolo nativo, Kafka SASL, SQS e SNS.
O compose usa `ghcr.io/danil0ws/lumenmq:cursor-v0.3-release-246b` e o
config `deploy/compose/config.toml`: admin em `127.0.0.1:19090`, Kafka SASL
em `127.0.0.1:19093` e SQS SigV4 em `127.0.0.1:18443`. Os segredos desse
arquivo valem só para o stack local de teste. Para reconstruir a imagem
localmente: `docker compose up -d --build`.

Exemplo para repetir o fluxo de branch com versão e tags:

```bash
git checkout -b cursor/v0.3-release-246b
# version = "0.3.0" em Cargo.toml
git push -u origin cursor/v0.3-release-246b
git tag -a v0.3.0 -m "LumenMQ 0.3.0"
git push origin v0.3.0
```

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
  **Compressão gzip/snappy/lz4/zstd** descomprimida (`src/codec.rs`; zstd via `ruzstd`).
  Com `acl_enforce = true`, produce/fetch/grupo/tópico exigem ACL ALLOW; `super_users` passam.
  Transações persistem em `txns.tsv` e markers no log.
- **SQS**: CreateQueue/DeleteQueue/GetQueueUrl/ListQueues, SendMessage(+Batch),
  ReceiveMessage (long-poll, VisibilityTimeout, redelivery), DeleteMessage
  (+Batch), ChangeMessageVisibility(+Batch), Get/SetQueueAttributes
  (RedrivePolicy → DLQ), PurgeQueue, FIFO (ordem por MessageGroupId, dedup
  5 min), DelaySeconds. Query protocol e JSON protocol.
- **SNS**: CreateTopic/DeleteTopic/ListTopics, Publish, Subscribe/
  Unsubscribe/ListSubscriptions, ConfirmSubscription; fanout para SQS e
  HTTP/HTTPS (retry exponencial até 20x), confirmação HTTP de subscription,
  **email via SMTP** (`smtp_host/smtp_port/smtp_from`, `smtp_user`/`smtp_password`,
  `smtp_tls = off|starttls|tls`).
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
- **Raft mínimo** (`raft_id` + `raft_peers`, `raft_token` opcional): eleição
  com restrição de log, log matching (`prevIndex`/`prevTerm`), commit por
  maioria, produce só no líder e failover. Sem membership dinâmica e sem snapshot.
- **CloudEvents 1.0**: padrão `cloudevents = "normalize"`. Payload cru é aceito e gravado como CloudEvents. Kafka usa modo binário (`ce-*` + valor original). Nativo e o log SQS usam JSON estruturado. `require` recusa evento sem `specversion`, `type`, `source` e `id`. `dataschema` aponta para o registry Avro (`POST /schemas/{subject}`).
- **Schema registry**: contrato Avro versionado em `schemas.jsonl`, compatibilidade `backward` (também `forward` e `none`). Payload JSON ou Avro Confluent (magic `0` + id) é validado no produce.
- **FIFO**: fila `.fifo` ou `FifoQueue=true`. Com `fifo = true`, o padrão FIFO vale para as filas. Ordem por `MessageGroupId`, dedup de 5 minutos.
- **DLQ e retry**: `sqs_auto_dlq = true` cria `{fila}-dlq` e aplica `maxReceiveCount` (`sqs_max_receive`, padrão 5). A mensagem volta após o visibility timeout; cada retry soma `sqs_retry_backoff_ms`. Ao atingir o limite, vai para a DLQ.
- **OTLP/HTTP**: `otlp_endpoint` exporta spans do tracer (produce, fetch, aws, dlq) com `traceparent` W3C em batch JSON.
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

Reproduzir: `cargo run --release --example bench` (in-process) e
`cargo run --release --example bench_net` (produce/fetch pelo protocolo nativo).

## Limites reais do subconjunto

| Item | Estado |
|---|---|
| Kafka transações | Subset funcional testado (commit/abort/read_committed); estado em `txns.tsv`, markers no log; fencing de epoch ainda é subset |
| producer_seq | Dedup idempotente por pid+sequence persistido em `txns.tsv` |
| Kafka Streams/ksqlDB | Runtime é biblioteca do cliente, não do broker; primitivas que ele usa (txn/sticky/ACL) existem, Streams em si não testado |
| Kafka ACLs | Create/Describe/Delete persistidas; enforcement com `acl_enforce = true` (padrão `false` para não quebrar clientes sem ACL) |
| sticky assignor | Assignor sticky do cliente funciona (teste real); cooperative-sticky não é exercitado neste repositório |
| Kafka compressão | gzip/snappy/lz4/zstd de entrada são descomprimidos; o fetch atual devolve RecordBatch descomprimido |
| CreateTopics RF | `replication_factor` é lido e ignorado; Metadata anuncia RF=1 |
| Kafka SASL | PLAIN + SCRAM-SHA-256 (full); minimal só PLAIN. Com `auth = sasl` a autenticação é obrigatória depois do handshake; `[sasl_users]` vazio não abre o broker |
| Kafka versões flexíveis | ApiVersions v4, Metadata v9, Produce v9, Fetch v12, SaslAuthenticate v2; demais APIs capadas na última não-flexível |
| Cliente Kafka real | **kafka-python**, **librdkafka/confluent-kafka** e **Java kafka-clients** testados no subconjunto produce/consume |
| SQS/SNS boto3 real | **boto3 testado** (SQS JSON+batch, MessageAttributes+MD5, SNS fanout SQS/email, SigV4 ok/403) |
| SNS email | SMTP com AUTH LOGIN e TLS/STARTTLS (`smtp_tls`); sem SMTP configurado enfileira em tópico interno |
| SQS estado de fila | Persistido (`sqs.tsv`, restart testado), inclusive MessageAttributes; escrita síncrona por request, sem WAL |
| Raft/replicação | Eleição, log matching, commit por maioria, recusa de escrita no seguidor, token de peer; sem membership dinâmica ou snapshot |
| CloudEvents | Padrão normalize; Kafka binário preserva o valor; nativo grava JSON estruturado |
| Schema registry | Avro subset + versões + backward; sem o protocolo completo do Confluent |
| SQS FIFO/DLQ | FIFO por grupo; auto DLQ e retry com backoff; redrive manual continua via RedrivePolicy |
| OTLP export | Tracer OTLP/HTTP JSON com traceparent; sem gRPC, sem amostragem |
| sendfile zero-copy | `FETCH_SENDFILE` nativo só em socket plain; fetch Kafka continua via buffer (framing) |
| Orçamentos RAM/CPU | RSS ocioso ~3.3 MB; 1k conexões RSS 19–20 MB, fetch p99 0.29–0.46 ms medidos |
| SNI/CRL/OCSP | SNI multi-cert e CRL testados com openssl; OCSP staple carregado de arquivo DER (resposta real do responder é responsabilidade do operador) |

## Testes

```bash
cargo test                        # unit + integração
cargo test --no-default-features  # minimal
cargo clippy --all-targets -- -D warnings
pip install kafka-python boto3 python-snappy lz4 zstandard confluent-kafka
python tests-real/test_real_clients.py  # kafka-python + boto3 reais
python tests-real/test_extras.py        # compressão/SCRAM/txn/ACL/sticky/SMTP/OTLP/Raft/sendfile/restart
python tests-real/test_alt_clients.py   # librdkafka, Java kafka-clients, SQS MessageAttributes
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

Ainda parcial: Streams não testado, Raft sem snapshot/membership, cooperative-sticky não exercitado.

O p99 de 2,71 ms citado antes não se reproduziu nesta revalidação; os números acima são os medidos de novo em `tests-real/bench_1k.py`.

## Pacotes desta linha

1. Hardening de staging (TLS, CHANGE_ME, admin token, limites).
2. Enforcement de ACL (`acl_enforce`, `super_users`).
3. Transações duráveis (`txns.tsv` + markers).
4. Clientes librdkafka/Java e SQS MessageAttributes.
5. Raft mínimo seguro (log matching, líder único, token, failover).
6. zstd, SMTP TLS/auth, benchmark de rede, docs.
