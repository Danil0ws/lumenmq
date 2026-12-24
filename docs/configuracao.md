# Configuração

O parser aceita um subconjunto de TOML: `chave = "texto"|inteiro|bool`,
`[seção]`, `[[listeners]]`, `[access_keys]` e `[sasl_users]`. Comentários
começam com `#`. Chaves desconhecidas são ignoradas.

Arquivos no repositório:

- `config.toml` — desenvolvimento local, loopback, `auth = "none"`.
- `config.staging.toml` — homologação, bind público com autenticação.
- `deploy/compose/config.toml` — stack Docker Compose de teste.

## Chaves raiz

| Chave | Padrão | Função |
|---|---|---|
| `data_dir` | `./data` | Diretório de logs, offsets, SQS/SNS, ACL, txn, schemas, Raft |
| `workers` | `4` | Lido e guardado; o accept atual abre uma thread por conexão e não usa este valor para dimensionar um pool |
| `segment_bytes` | `67108864` | Tamanho alvo do segmento de log |
| `flush_interval_ms` | `100` | Intervalo da thread de group-commit (mínimo efetivo 10 ms) |
| `flush_bytes` | `1048576` | Se > 0, faz sync da partição quando os bytes sujos atingem o limiar |
| `max_connections` | `1024` | Conexões simultâneas; o accept recusa o excedente |
| `retention_ms` | `604800000` (7 dias) | GC remove segmentos antigos além do último |
| `retention_bytes` | `0` | Se > 0, GC também limita bytes por partição |
| `max_pending_bytes` | `67108864` | Backpressure por partição no produce |
| `fsync_on_produce` | `false` | `sync_data` após cada append |
| `admin_token` ou `token` | vazio | Protege `/metrics`, `/debug/*` e `/schemas` |
| `region` | `us-east-1` | Região nos ARNs SQS/SNS |
| `advertised_host` ou `advertised` | vazio | Host anunciado quando o bind é `0.0.0.0`/`::` |
| `log_level` | vazio | Se preenchido, substitui `LUMENMQ_LOG` |
| `cloudevents` | `normalize` | `off`, `normalize` ou `require` |
| `schema_enforce` | `false` | Exige `dataschema` no evento |
| `schema_compat` | `backward` | `backward`, `forward` ou `none` |
| `fifo` | `false` | Trata filas SQS como FIFO mesmo sem sufixo `.fifo` |
| `sqs_auto_dlq` | `true` | Cria `{fila}-dlq` e aplica `maxReceiveCount` |
| `sqs_max_receive` | `5` | Limite de receives antes da DLQ (mínimo efetivo 1) |
| `sqs_retry_backoff_ms` | `1000` | Soma `backoff * receive_count` ao visibility timeout |
| `acl_enforce` | `false` | Se `true`, Kafka exige ACL ALLOW |
| `super_users` | vazio | Lista separada por vírgula; passam no enforcement |
| `smtp_host` / `smtp_port` / `smtp_from` | vazio / `25` / `lumenmq@localhost` | Entrega SNS email |
| `smtp_user` / `smtp_password` | vazio | AUTH LOGIN quando preenchidos |
| `smtp_tls` | `off` | `off`, `starttls` ou `tls` |
| `smtp_tls_insecure` | `false` | Relaxa verificação TLS do cliente SMTP |
| `otlp_endpoint` | vazio | URL OTLP/HTTP JSON; vazio desliga o export |
| `raft_id` | `0` | Id deste nó |
| `raft_peers` | vazio | Peers `host:porta` do protocolo nativo, separados por vírgula |
| `raft_token` | vazio | Token dos RPCs `RAFT_VOTE`/`RAFT_APPEND` |

`LUMENMQ_LOG` define o nível inicial (`error`, `warn`, `info`, `debug`,
`trace`). Sem a variável, o padrão é `info`.

## Listeners

Cada `[[listeners]]` tem:

| Campo | Valores |
|---|---|
| `name` | Identificador usado no reload |
| `bind` | `host:porta` |
| `protocol` | `lumen`, `kafka`, `aws-http`, `http` |
| `tls` | `off`, `on`, `tls`, `mtls` |
| `auth` | `none`, `sasl`, `sigv4`, `mtls` |
| `cert` / `key` | PEM do servidor; obrigatórios se TLS estiver ligado |
| `client_ca` | CA de cliente; obrigatória para mTLS |
| `certs_dir` | SNI: `certs_dir/<hostname>/{server.cert,server.key,ocsp.der}` |
| `crl` | CRL PEM de cliente |
| `ocsp` | Staple OCSP em DER |
| `advertise` | `host:porta` anunciado a clientes Kafka/SQS |

`tls = "on"` equivale a TLS servidor. mTLS exige `tls` ligado **e**
`client_ca`, tanto com `tls = "mtls"` quanto com `auth = "mtls"`.

Host anunciado, nesta ordem: `advertise` do listener; senão o host do bind
se não for unspecified; senão `advertised_host`; senão `/etc/hostname`;
senão `127.0.0.1`. Com TLS no listener AWS, o `QueueUrl` sai em `https://`.

## Autenticação

### SASL (Kafka)

`auth = "sasl"` no listener Kafka. Mecanismos: PLAIN e SCRAM-SHA-256 na
feature `full`; a `minimal` anuncia só PLAIN. Depois do handshake, qualquer
API que não seja ApiVersions (18), SaslHandshake (17) ou SaslAuthenticate
(36) exige autenticação. `[sasl_users]` vazio recusa o start.

### SigV4 (SQS/SNS)

`auth = "sigv4"` no listener `aws-http`. Verifica canonical request, cadeia
HMAC-SHA256, janela de ±15 minutos e comparação constant-time. Falha
devolve 403 `SignatureDoesNotMatch`. `[access_keys]` vazio recusa o start.
Na feature `minimal`, SigV4 não está disponível.

### Admin token

Com `admin_token` preenchido, `/metrics`, `/debug/vars`, `/debug/threads` e
`/schemas*` exigem o header `X-Admin-Token`. `/healthz` e `/readyz`
permanecem abertos.

Com `admin_token` vazio, um listener `http` fora de loopback é reescrito
para `127.0.0.1` no start e o log registra o aviso.

### TLS / mTLS

Feature `full`: TLS 1.2/1.3 via rustls, ALPN por protocolo (`kafka`,
`http/1.1`, `lumenmq/1`). Handshake ocorre antes do parse. Certificado de
cliente revogado na CRL é rejeitado. OCSP staple vem de arquivo; a
obtenção da resposta do responder fica com o operador.

### Protocolo nativo

O protocolo nativo não implementa SASL nem SigV4. Bind fora de loopback
com `auth` vazio ou `none` recusa o start. Mantenha o nativo em
`127.0.0.1`.

### Placeholders

O start recusa qualquer segredo cujo texto contenha `CHANGE_ME`
(maiúsculas/minúsculas): `admin_token`, `smtp_password`, `raft_token`,
senhas SASL e secrets de access key.

## Recarga SIGHUP

SIGHUP relê o arquivo e aplica, sem reabrir sockets nem `data_dir`:

- `sasl_users`, `access_keys`, `admin_token`, `advertised_host`
- `flush_bytes`, `max_connections`, `acl_enforce`, `super_users`
- `cloudevents`, `schema_enforce`, `schema_compat`, `fifo`
- `sqs_auto_dlq`, `sqs_max_receive`, `sqs_retry_backoff_ms`
- `otlp_endpoint`, `log_level`
- por listener: `auth`, `cert`, `key`, `client_ca`, `certs_dir`, `crl`,
  `ocsp`, `advertise`

Bind, protocolo, modo TLS, `data_dir` e inclusão/remoção de listener
exigem restart. O valor antigo permanece e o log avisa.

SMTP (`smtp_*`) e Raft (`raft_id`, `raft_peers`, `raft_token`) **não**
entram no reload; alteração pede restart.

## Perfis

**Local (`config.toml`)**: quatro listeners em loopback, CloudEvents
normalize, DLQ automática ligada, schema enforce desligado.

**Staging (`config.staging.toml`)**: nativo em loopback; Kafka e AWS em
`0.0.0.0` com TLS, SASL e SigV4; admin em `0.0.0.0` com `admin_token`.
Os certificados esperados estão em `/etc/lumenmq/tls/server.cert` e
`server.key`.

**Compose (`deploy/compose/config.toml`)**: Kafka SASL e SQS SigV4 sem
TLS; admin com `admin_token = "compose-admin-token"`; `advertised_host =
"127.0.0.1"`. Credenciais: usuário SASL `lumen` / `compose-sasl-secret`,
access key `AKIDCOMPOSE` / `compose-aws-secret`.
