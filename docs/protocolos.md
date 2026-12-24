# Protocolos

O mesmo processo abre listeners independentes. Tópicos, filas SQS e
tópicos SNS compartilham o storage em `data_dir`. Produce de cliente
passa pelo envelope CloudEvents, salvo `cloudevents = "off"` e entradas
internas Raft/txn.

## Protocolo nativo (`protocol = "lumen"`)

Frame: `[u32 len big-endian][header UTF-8 até \n][payload]`. Frame maior
que 64 MiB é recusado.

| Comando | Efeito |
|---|---|
| `PING` | `OK pong` |
| `CREATE topic partitions` | Cria o tópico; partições limitadas a 1–256 |
| `PRODUCE topic partition keylen` | Payload = key \|\| value; resposta `OK partição offset` |
| `FETCH topic partition offset max` | `max` limitado a 1–10000; até 16 MiB |
| `COMMIT group topic partition offset` | Persiste o offset do grupo |
| `OFFSET group topic partition` | Offset commitado, ou `-1` |
| `TOPICS` | Lista nomes |
| `FETCH_SENDFILE topic partition offset` | `sendfile(2)` em socket plain; senão fallback de fetch |
| `RAFT_VOTE` / `RAFT_APPEND` | RPC interno; exige `raft_token` quando configurado |

Com CloudEvents `normalize`, o valor gravado no log nativo é JSON
estruturado (`specversion`, `id`, `source`, `type`, `data`,
`traceparent`). FETCH devolve esse JSON no campo value.

Não há autenticação neste protocolo.

## Kafka (`protocol = "kafka"`)

Subconjunto do wire protocol. Frame maior que 100 MiB fecha a conexão.
APIs não listadas respondem `UNSUPPORTED_VERSION` (35).

| API | Key | Versões anunciadas |
|---|---|---|
| Produce | 0 | 0–9 (flexível em v9) |
| Fetch | 1 | 0–12 (flexível em v12, long-poll) |
| ListOffsets | 2 | 0–5 |
| Metadata | 3 | 0–9 (flexível em v9) |
| OffsetCommit | 8 | 0–5 |
| OffsetFetch | 9 | 0–5 |
| FindCoordinator | 10 | 0–2 (sempre o broker local) |
| JoinGroup | 11 | 0–5 |
| Heartbeat | 12 | 0–3 |
| LeaveGroup | 13 | 0–3 |
| SyncGroup | 14 | 0–3 |
| DescribeGroups | 15 | 0–4 |
| ListGroups | 16 | 0–2 |
| SaslHandshake | 17 | 0–1 |
| ApiVersions | 18 | 0–4 (flexível a partir de v3) |
| CreateTopics | 19 | 0–4 |
| DeleteTopics | 20 | 0–3 |
| InitProducerId | 22 | 0–1 |
| AddPartitionsToTxn | 24 | 0–2 |
| AddOffsetsToTxn | 25 | 0–2 |
| EndTxn | 26 | 0–2 |
| TxnOffsetCommit | 28 | 0–2 |
| CreateAcls | 29 | 1 |
| DescribeAcls | 30 | 1 |
| DeleteAcls | 31 | 1 |
| DescribeConfigs | 32 | 0–3 |
| SaslAuthenticate | 36 | 0–2 (flexível em v2) |

Compressão de entrada: gzip, snappy, lz4 e zstd são descomprimidos
(`src/codec.rs`; teto de 512 MiB). O produce de resposta reescreve
RecordBatch v2 **sem** compressão. MessageSet v0/v1 é decodificado.

`CreateTopics` lê `replication_factor` e ignora o valor. Metadata anuncia
RF=1.

Consumer groups: Join/Sync/Heartbeat/Leave. Membros sem heartbeat por
mais de 30 s são removidos. Offsets commitados persistem em
`data_dir/offsets/`. O membership do grupo fica em memória.

Transações: InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, EndTxn,
TxnOffsetCommit. Estado e dedup idempotente (pid+sequence) persistem em
`txns.tsv`. Markers de commit/abort entram no log. Fetch
`read_committed` filtra abortadas.

ACLs: Create/Describe/Delete persistem em `acls.tsv`. Com
`acl_enforce = true`, produce, fetch, grupo, criação/remoção de tópico e
operações de ACL consultam ALLOW/DENY. Principal vazio é recusado.
`super_users` passam. Com `acl_enforce = false` (padrão), a checagem
sempre permite.

Com CloudEvents `normalize`, o produce Kafka grava o **valor original** e
headers `ce-*` mais `traceparent` (modo binário).

Clientes exercitados em `tests-real/`: kafka-python, librdkafka
(`confluent-kafka`) e Java `kafka-clients`. Kafka Streams não faz parte
da suíte.

## SQS (`protocol = "aws-http"`)

Query protocol (`Action=...`) e JSON (`Content-Type` JSON ou
`X-Amz-Target`). Conta fixa nos ARNs: `000000000000`.

Ações:

- CreateQueue, DeleteQueue, GetQueueUrl, ListQueues
- SendMessage, SendMessageBatch
- ReceiveMessage (long-poll; `MaxNumberOfMessages` 1–10;
  `WaitTimeSeconds` 0–20)
- DeleteMessage, DeleteMessageBatch
- ChangeMessageVisibility, ChangeMessageVisibilityBatch
- GetQueueAttributes, SetQueueAttributes, PurgeQueue

CreateQueue sem `QueueName` devolve 400 `MissingParameter`. Fila FIFO:
nome `.fifo`, atributo `FifoQueue=true`, ou `fifo = true` no config. Com
`fifo = false`, `FifoQueue=true` em nome sem `.fifo` devolve 400.

SendMessage em fila FIFO exige `MessageGroupId`. Deduplicação: 5 minutos
por `MessageDeduplicationId`; se o id vier vazio, o padrão é MD5 do body
(`ContentBasedDeduplication` vale verdadeiro quando o atributo não está
`false`). Ordem FIFO: um grupo bloqueia enquanto houver mensagem
invisível desse grupo.

Cada fila padrão ganha um tópico interno `sqs-{nome}` (4 partições; FIFO
usa 1). VisibilityTimeout padrão: 30 s. Estado da fila persiste em
`sqs.tsv` após cada request AWS.

DLQ automática (`sqs_auto_dlq = true`): CreateQueue cria `{nome}-dlq`
(ou `{base}-dlq.fifo`) e grava `RedrivePolicy` com
`maxReceiveCount = sqs_max_receive`. No receive, a mensagem volta após
`VisibilityTimeout + sqs_retry_backoff_ms * receive_count_anterior`. Ao
atingir o limite, vai para a DLQ. `SetQueueAttributes` com
`RedrivePolicy` substitui destino e limite. O GC periódico também
redireciona mensagens esgotadas.

`GetQueueAttributes` devolve `QueueArn`,
`ApproximateNumberOfMessages`, `VisibilityTimeout`, `FifoQueue` e, se
houver DLQ, `RedrivePolicy`.

## SNS

Ações:

- CreateTopic, DeleteTopic, ListTopics
- Publish (`TopicArn` ou `TargetArn`)
- Subscribe, Unsubscribe, ConfirmSubscription
- ListSubscriptions, ListSubscriptionsByTopic
- SetSubscriptionAttributes, GetSubscriptionAttributes (resposta XML
  vazia)

Subscribe `sqs` confirma na hora. Subscribe `http`/`https` fica
`pending confirmation` e o broker POSTA `SubscriptionConfirmation` com
`Token` igual ao `SubscriptionArn`. `ConfirmSubscription` aceita esse
ARN no campo `Token`.

Fanout só para subscriptions confirmadas do tópico:

- `sqs`: SendMessage na fila (nome extraído do endpoint/ARN)
- `http`/`https`: POST JSON `Notification`, até 20 tentativas com backoff
- `email` / `email-json`: SMTP se `smtp_host` estiver definido; senão
  enfileira em `sns-email-{tópico}`

Publish grava no tópico interno `sns-{nome}`.

`ListSubscriptionsByTopic` hoje devolve a mesma lista que
`ListSubscriptions`. Ver [problemas-conhecidos.md](problemas-conhecidos.md).

Ação ausente: 400 `MissingAction`. Ação desconhecida: 400
`InvalidAction`.
