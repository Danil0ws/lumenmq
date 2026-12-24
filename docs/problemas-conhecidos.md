# Problemas conhecidos

Itens confirmados no código em `main` (commit `1bc5ce5`). Não são
corrigidos nesta documentação.

## SNS `ListSubscriptionsByTopic` não filtra `TopicArn`

Em `src/http_aws.rs`, `ListSubscriptions` e `ListSubscriptionsByTopic`
caem no mesmo braço. A resposta serializa **todas** as subscriptions,
sem ler `TopicArn`.

## Playground: autofill de ARN SNS

Em `deploy/dashboard/index.html`, `remember()` pega o **primeiro**
`<TopicArn>` ou `<SubscriptionArn>` de qualquer resposta. `ListTopics` e
`ListSubscriptions` sobrescrevem o campo. Subscribe e ações seguintes
podem ir para outro tópico se o valor não for digitado de novo.

## Playground: `ConfirmSubscription` sem `Token`

O formulário padrão de `ConfirmSubscription` envia `TopicArn` e `Token`.
`Subscribe` com protocolo `sqs` devolve `SubscriptionArn` e não devolve
`Token`. `remember()` só preenche `Token` se achar `"Token":"..."` ou
`Token=` no texto. No fluxo SQS da UI, `Token` fica vazio e o broker
responde 404 `NotFound`. O broker aceita o `SubscriptionArn` como
`Token` quando esse valor é enviado.

## `ChangeMessageVisibilityBatch` devolve resultado vazio

O handler aplica a nova visibility em cada
`ChangeMessageVisibilityBatchRequestEntry.{i}` e responde 200 com
`ChangeMessageVisibilityBatchResult` vazio. Não há
`ChangeMessageVisibilityBatchResultEntry` nem lista `Failed`.
