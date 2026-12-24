# LumenMQ

Broker de mensageria append-only em Rust, binário único. Versão atual no
`Cargo.toml`: **0.3.0**. Licença MIT.

Três protocolos no mesmo processo:

- **nativo** (`lumen`): frames length-prefixed para produce/fetch/commit.
- **Kafka**: subconjunto do wire protocol (não é um drop-in completo).
- **SQS e SNS**: subconjunto HTTP Query/JSON (não é um drop-in completo).

O envelope padrão de produce é **CloudEvents 1.0** (`cloudevents = "normalize"`).
Há um registry Avro em `/schemas`, filas FIFO, DLQ automática com backoff de
retry e tracer OpenTelemetry (OTLP/HTTP JSON).

Dependências: `rustls`, `rustls-pemfile`, `webpki-roots` e `ring` na feature
`full` (padrão); `ruzstd` para descompressão zstd. A feature `minimal`
(`--no-default-features`) desliga TLS, SigV4 e SCRAM.

Leia [docs/limites.md](docs/limites.md) antes de usar fora de desenvolvimento.

## Documentação

| Página | Conteúdo |
|---|---|
| [docs/inicio-rapido.md](docs/inicio-rapido.md) | Build, execução, Docker, Compose, imagens GHCR |
| [docs/configuracao.md](docs/configuracao.md) | TOML, bind, SASL, SigV4, admin token, TLS/mTLS, SIGHUP |
| [docs/protocolos.md](docs/protocolos.md) | Nativo, Kafka, SQS, SNS |
| [docs/admin-api.md](docs/admin-api.md) | Health, métricas, debug, schema registry |
| [docs/operacao.md](docs/operacao.md) | systemd, storage, observabilidade, Raft |
| [docs/playground.md](docs/playground.md) | Dashboard do Compose |
| [docs/limites.md](docs/limites.md) | Limites que o código aplica e o que o subconjunto não cobre |
| [docs/problemas-conhecidos.md](docs/problemas-conhecidos.md) | Comportamentos confirmados no código atual |

## Início rápido

```bash
cargo build --release
./target/release/lumenmq --config config.toml
```

`config.toml` escuta em `127.0.0.1` com `auth = "none"`:

| Listener | Porta | Protocolo |
|---|---|---|
| native | 9092 | `lumen` |
| kafka | 9093 | `kafka` |
| aws | 8443 | `aws-http` (SQS + SNS) |
| admin | 9090 | `http` |

```bash
curl -s http://127.0.0.1:9090/healthz
curl -s http://127.0.0.1:9090/readyz
```

Playground local (imagem + dashboard):

```bash
docker compose up -d --build
python3 deploy/compose/smoke.py
```

O dashboard fica em `http://127.0.0.1:18080`. Detalhes em
[docs/inicio-rapido.md](docs/inicio-rapido.md).

## Testes

```bash
cargo test
cargo test --no-default-features
cargo clippy --all-targets -- -D warnings
pip install kafka-python boto3 python-snappy lz4 zstandard confluent-kafka
python tests-real/test_real_clients.py
python tests-real/test_extras.py
python tests-real/test_alt_clients.py
python tests-real/test_tls.py
python tests-real/test_homologacao.py
python tests-real/bench_1k.py
```

O CI (`.github/workflows/ci.yml`) roda fmt, clippy, testes full e minimal,
build da imagem, recusa de start sem config montado, `/healthz` com config
válido e o smoke do Compose.

Benchmarks reproduzíveis: `cargo run --release --example bench` (in-process)
e `cargo run --release --example bench_net` (protocolo nativo). Os números
dependem da máquina; este README não fixa medições.
