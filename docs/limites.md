# Limites

Valores e recusas que o código aplica hoje. Isto descreve o subconjunto;
não é uma tabela de especificação externa.

## Processo e rede

| Item | Comportamento |
|---|---|
| Frame nativo | Recusa acima de 64 MiB |
| Frame Kafka | Recusa acima de 100 MiB |
| Headers HTTP | Recusa acima de 1 MiB |
| `max_connections` | Accept extra é fechado; padrão 1024 (Compose: 256) |
| Produce | Recusa se `pending_bytes + payload > max_pending_bytes` |
| Partições por tópico | `create_topic` limita a 1–256 |
| Nome de tópico | Vazio, `/` ou `..` é inválido |
| Fetch nativo `max` | 1–10000 registros, até 16 MiB |
| Descompressão Kafka | Teto 512 MiB por batch |
| Grupo Kafka | Membro some após 30 s sem heartbeat |
| SigV4 | Relógio fora de ±900 s é rejeitado |
| Admin sem token | Bind HTTP público vira `127.0.0.1` |
| Nativo sem auth | Bind fora de loopback recusa o start |
| Segredo `CHANGE_ME` | Recusa o start |
| Feature `minimal` | Listener TLS falha no handshake; SigV4/SCRAM indisponíveis |

## Kafka

- APIs fora da tabela em [protocolos.md](protocolos.md) → erro 35.
- Versões flexíveis só em ApiVersions ≥3, Metadata ≥9, Produce ≥9,
  Fetch ≥12, SaslAuthenticate ≥2.
- `replication_factor` de CreateTopics é ignorado; Metadata anuncia RF=1
  e um broker.
- Fetch long-poll: `max_wait` limitado a 0–30000 ms.
- Fetch devolve RecordBatch descomprimido, sem compressão de saída.
- DescribeConfigs responde configs fixos, não o TOML do processo.
- FindCoordinator aponta sempre para este broker.
- Com `acl_enforce = false`, ACLs são só armazenamento.
- SASL obrigatório só quando o listener tem `auth = "sasl"`.
- Estado de membership de grupo não sobrevive a restart; offsets
  commitados sim.

## SQS / SNS

- Conta nos ARNs: `000000000000`.
- Receive: no máximo 10 mensagens; wait no máximo 20 s.
- FIFO: `MessageGroupId` obrigatório em SendMessage; dedup 300 s.
- `SendMessageBatch` não repete a checagem de `MessageGroupId` do
  SendMessage; `sqs_send` usa grupo `default` se o campo vier vazio.
- JSON protocol lê um conjunto fixo de chaves; não cobre todo o modelo
  AWS.
- SNS ListTopics, subscriptions e várias respostas SNS saem só em XML.
- `SetSubscriptionAttributes` / `GetSubscriptionAttributes` devolvem XML
  vazio.
- Fanout HTTP/HTTPS e confirmação de subscription: até 20 tentativas.
- SMTP de saída depende de `smtp_host`; sem ele, email cai numa fila
  interna.
- `GetQueueUrl` monta a URL mesmo se a fila ainda não existir.
- `DeleteQueue` remove a fila da memória/`sqs.tsv` e não apaga o tópico
  interno `sqs-{nome}`.

## CloudEvents e schema

- `cloudevents` só aceita `off`, `normalize`, `require`.
- Evento estruturado ou binário precisa de `id`, `source` e `type`.
- Schema: subconjunto Avro listado em [admin-api.md](admin-api.md).
- Compatibilidade compara o último schema do subject; `forward` inverte
  leitor/escritor; `none` aceita qualquer schema parseável.

## Durabilidade e cluster

- Group-commit padrão: perda possível dos últimos writes num crash.
- SQS: escrita síncrona de `sqs.tsv` por request, sem WAL.
- Raft: sem membership dinâmica e sem snapshot; peers fixos no config.
- sendfile: só `FETCH_SENDFILE` em socket plain. TLS e fetch Kafka usam
  buffer.

## O que este repositório não cobre

- Drop-in completo de Kafka, SQS ou SNS.
- Quotas, rate limit, multi-tenancy, AlterConfigs, DeleteRecords.
- Protocolo Confluent Schema Registry.
- OTLP gRPC.
- Pacotes deb/rpm, Helm, guia de upgrade de formato on-disk.
- Kafka Streams / ksqlDB (não há teste).
