# Playground

O dashboard do Compose (`deploy/dashboard/`) é um servidor Python na
porta 8080 do namespace de rede do broker. No host:
`http://127.0.0.1:18080`.

A página mostra a versão (`LumenMQ 0.3.0`), consulta health e dispara
ações contra admin, protocolo nativo, Kafka SASL, SQS e SNS. As
credenciais vêm das variáveis de ambiente do serviço `dashboard` no
`docker-compose.yml` e coincidem com `deploy/compose/config.toml`.

## HTTP do dashboard

| Caminho | Função |
|---|---|
| `GET /` | UI |
| `GET /api/healthz` | Encaminha `/healthz` do admin |
| `GET /api/readyz` | Encaminha `/readyz` |
| `GET /api/catalog` | Lista as ações disponíveis |
| `POST /api/play` | Executa `{"area","action","params"}` |

`POST /api/play` devolve `{"ok": true, "result": ...}` quando o
dashboard conseguiu falar com o broker. Erro de transporte ou ação
desconhecida: HTTP 400 e `ok: false`. Um 4xx do broker SQS/SNS ainda
pode vir com `ok: true`; o status real fica em `result.status`.

O registry só é **listado** (`admin.schemas` → `GET /schemas`). O
registro (`POST /schemas/{subject}`) faz-se na porta admin.

## Ações

Admin: `healthz`, `readyz`, `metrics`, `vars`, `threads`, `schemas`.

Nativo: `ping`, `topics`, `create`, `produce`, `fetch`, `commit`,
`offset`, `fetch_sendfile`.

Kafka: `sasl`, `api_versions`, `metadata`, `create_topic`,
`delete_topic`, `produce`, `fetch`, `list_offsets`, `commit`,
`offset_fetch`. O parser do playground devolve key/value; os headers
`ce-*` existem no fio e não aparecem nesse JSON.

SQS: as ações listadas em [protocolos.md](protocolos.md). O formulário
não tem campo `MessageGroupId`; fila FIFO precisa ser exercitada por
`POST /api/play` com esse parâmetro.

SNS: CreateTopic, DeleteTopic, ListTopics, Publish, Subscribe,
Unsubscribe, ListSubscriptions, ListSubscriptionsByTopic,
ConfirmSubscription.

O smoke `deploy/compose/smoke.py` cobre um subconjunto dessas ações.

Limitações da UI estão em
[problemas-conhecidos.md](problemas-conhecidos.md).
