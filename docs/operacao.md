# Operação

## systemd

Unit: `packaging/lumenmq.service`. Usuário `lumenmq`, config
`/etc/lumenmq/config.toml`, dados em `/var/lib/lumenmq`, `SIGHUP` no
reload, `SIGTERM` no stop, `Restart=on-failure`.

```bash
sudo useradd --system --home /var/lib/lumenmq --shell /usr/sbin/nologin lumenmq
sudo install -m 755 target/release/lumenmq /usr/local/bin/lumenmq
sudo mkdir -p /etc/lumenmq /var/lib/lumenmq
sudo cp config.staging.toml /etc/lumenmq/config.toml
# substitua CHANGE_ME_* e ajuste advertised_host / certificados
sudo chown -R lumenmq:lumenmq /var/lib/lumenmq
sudo cp packaging/lumenmq.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now lumenmq
sudo systemctl reload lumenmq
```

A unit restringe escrita a `/var/lib/lumenmq` (`ProtectSystem=strict`).
Certificados e config precisam ser legíveis pelo usuário do serviço.

## Sinais

- `SIGHUP`: recarga parcial. Ver [configuracao.md](configuracao.md).
- `SIGTERM` / `SIGINT`: `/healthz` passa a 503, `/readyz` a 503, flush
  de logs, `sqs.tsv`, `sns.tsv` e `acls.tsv`.

## Layout de `data_dir`

| Caminho | Conteúdo |
|---|---|
| `topics/{nome}/{partição}/` | Segmentos `{offset:020}.log` e `.idx` |
| `meta.dat` | Linhas `TOPIC\tnome\tpartições` |
| `offsets/` | Offsets commitados de grupo |
| `sqs.tsv` | Filas, mensagens, visibility, DLQ, atributos |
| `sns.tsv` | Subscriptions |
| `acls.tsv` | ACLs Kafka |
| `txns.tsv` | Transações, pid commit/abort, producer_seq |
| `schemas.jsonl` | Registry Avro |
| `raft.state`, `raft.log` | Estado Raft quando `raft_peers` está definido |

Registro no log: `[u32 len][u32 crc32][payload]`. No boot, o recovery
trunca no primeiro frame inválido. Índice esparso (~4 KiB) com mmap no
Linux. `fallocate` reserva o segmento. GC a cada 60 s aplica
`retention_ms` e `retention_bytes` e também redrive de DLQ.

Não há WAL separado. Com `fsync_on_produce = false`, um crash pode
perder writes ainda não sincronizados pelo group-commit
(`flush_interval_ms` / `flush_bytes`). Offsets de grupo usam sync no
commit. SQS grava `sqs.tsv` a cada request AWS (rename via `.tmp`).

Backup: pare o processo ou aceite o último flush e copie `data_dir`.
Não há ferramenta de restore além de reabrir o diretório.

## Observabilidade

- Logs: uma linha JSON por evento em stderr (`ts`, `level`, `component`,
  `msg`, `trace_id`).
- Health e métricas: [admin-api.md](admin-api.md).
- Tracing: `otlp_endpoint` e `traceparent`.

## Raft

Com `raft_peers` preenchido, uma thread faz eleição, heartbeat e
replicação de produce pelo protocolo nativo. Produce de cliente só no
líder; seguidor devolve erro `not leader` (Kafka mapeia para código 6).
Commit exige maioria. Há restrição de log na eleição e log matching
(`prevIndex`/`prevTerm`). `raft_token` autentica `RAFT_VOTE` e
`RAFT_APPEND`.

Não há membership dinâmica nem snapshot. Metadata Kafka continua
anunciando um único broker / RF=1. Trate Raft como replicação mínima
deste subconjunto, não como cluster Kafka.

Cada nó precisa alcançar o listener nativo dos peers. Esse listener não
deve ficar público sem isolamento de rede: o protocolo nativo não tem
SASL/SigV4.

## Portas padrão

| Perfil | Nativo | Kafka | SQS/SNS | Admin | Dashboard |
|---|---|---|---|---|---|
| `config.toml` | 127.0.0.1:9092 | 127.0.0.1:9093 | 127.0.0.1:8443 | 127.0.0.1:9090 | — |
| `config.staging.toml` | 127.0.0.1:9092 | 0.0.0.0:9093 | 0.0.0.0:8443 | 0.0.0.0:9090 | — |
| Compose | interno 9092 | host 19093 | host 18443 | host 19090 | host 18080 |
