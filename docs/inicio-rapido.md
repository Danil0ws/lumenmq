# Início rápido

Versão do binário: `lumenmq 0.3.0` (`Cargo.toml`). `rust-version` mínimo: 1.85.

## Build e execução

```bash
cargo build --release                         # feature full (TLS/mTLS/SigV4/SCRAM)
cargo build --release --no-default-features   # minimal
./target/release/lumenmq --config config.toml
./target/release/lumenmq --help
./target/release/lumenmq --version
```

Sem `--config`, o processo lê `config.toml` no diretório atual. Se o arquivo
não existir, o start falha com `cannot read config`.

`config.toml` é o perfil local: bind `127.0.0.1`, `auth = "none"`.
`config.staging.toml` é o perfil de homologação: Kafka e AWS em `0.0.0.0`,
TLS, SASL, SigV4, `advertised_host` e `admin_token`. Troque todo valor
`CHANGE_ME_*` antes de subir; o start recusa esses placeholders.

## Docker

A imagem **não** traz config nem credencial. Sem o volume
`/etc/lumenmq/config.toml` o processo recusa o start. `SIGTERM` faz flush do
estado durável.

```bash
docker build -t lumenmq .
docker run --rm -p 9090:9090 -p 9093:9093 -p 8443:8443 \
  -v lumenmq-data:/var/lib/lumenmq \
  -v "$PWD/config.staging.toml:/etc/lumenmq/config.toml:ro" \
  -v "$PWD/tls:/etc/lumenmq/tls:ro" \
  lumenmq
```

A imagem expõe 9090, 9092, 9093 e 8443. O protocolo nativo no staging fica
em loopback dentro do container.

## Imagens no GHCR

O workflow `.github/workflows/docker-publish.yml` publica
`ghcr.io/danil0ws/lumenmq` em push para `main`, branches `cursor/**` e tags
`v*`. Pull requests constroem a imagem e não publicam.

Tags geradas:

| Evento | Tags |
|---|---|
| branch | nome da branch (`/` vira `-`) e `sha-<commit curto>` |
| `main` | as da branch, mais `latest` |
| tag `v*` | `{{version}}` e `v{{version}}` (ex.: `0.3.0` e `v0.3.0`) |

```bash
docker pull ghcr.io/danil0ws/lumenmq:latest
docker pull ghcr.io/danil0ws/lumenmq:main
```

A tag Git `v0.3.0` aponta para um commit anterior ao `main` atual. Prefira
`latest` ou `main` quando quiser o código desta linha, ou reconstrua a
imagem a partir do checkout.

## Docker Compose (playground)

`docker-compose.yml` sobe o broker e o dashboard. Portas no host:

| Host | Container | Serviço |
|---|---|---|
| 19090 | 9090 | admin |
| 19093 | 9093 | Kafka SASL |
| 18443 | 8443 | SQS/SNS SigV4 |
| 18080 | 8080 | dashboard |

A porta nativa 9092 **não** é publicada. O dashboard usa
`network_mode: service:lumenmq` e alcança `127.0.0.1:9092` dentro do
namespace do broker.

Imagem padrão do Compose:

```text
ghcr.io/danil0ws/lumenmq:cursor-cloudevents-schema-246b
```

`pull_policy: missing`. Sobrescreva com `LUMENMQ_IMAGE`. Config montado:
`deploy/compose/config.toml` (segredos só para este stack local).

```bash
docker compose pull
docker compose up -d
# ou reconstruir a partir do checkout:
docker compose up -d --build
python3 deploy/compose/smoke.py
```

O smoke espera `/healthz`, exige `X-Admin-Token` em `/metrics`, autentica
Kafka SASL PLAIN, cria uma fila SQS com SigV4 e exercita o playground
(admin, nativo, Kafka, SQS, SNS).

Dashboard: [docs/playground.md](playground.md).
