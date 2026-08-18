# queue-patterns 📬

[![CI](https://github.com/LipehLage/queue-patterns/actions/workflows/ci.yml/badge.svg)](https://github.com/LipehLage/queue-patterns/actions/workflows/ci.yml)

Padrões de resiliência em mensageria que usei por anos em produção na
logística — retry com backoff, dead-letter queue e consumidor idempotente —
destilados em um projeto pequeno, testado e executável em qualquer máquina.

Quando o sistema processa eventos de embarque e um downstream fica fora do ar,
perder mensagem não é opção: a mensagem espera, tenta de novo e, se nada
resolver, estaciona numa fila de análise em vez de sumir. Este repo mostra o
mecanismo completo com RabbitMQ real — e com um modo demo em memória que roda
sem Docker e sem broker.

## Stack

| Camada | Tecnologia |
|---|---|
| Broker | RabbitMQ 3.13 (TTL + dead-letter exchange) |
| Cliente | Python 3.12 + pika |
| Orquestração | Docker Compose (broker + consumer + producer) |
| Testes | pytest — unitários + integração contra RabbitMQ real no CI |
| CI | GitHub Actions (3 jobs: testes, integração, build do compose) |

## Topologia

```
                       ┌──────────────────┐
 producer ────────────▶│  shipments.work  │◀───────────────────────┐
                       └────────┬─────────┘                        │
                                ▼                                  │ TTL venceu:
                            consumer                               │ DLX devolve
                          │           │                            │ à fila de
                       ok │           │ falha transitória          │ trabalho
                          ▼           ▼                            │
                         ack   tentativas restam?          ┌───────┴────────────┐
                                  │        │               │ shipments.retry.5s │
                                  │ sim ───┼──── publica ─▶│ shipments.retry.15s│
                                  │ não    │               │ shipments.retry.60s│
                                  ▼        │               └────────────────────┘
                       ┌──────────────────┐    (filas de espera, sem consumidor)
                       │  shipments.dlq   │
                       └──────────────────┘
                    parking lot para análise
```

## Rodando sem instalar nada além de Python

```bash
pip install -r requirements.txt
python -m queue_patterns demo
```

A demo executa o fluxo completo em memória com eventos determinísticos
(seed fixa): mensagens que processam de primeira, mensagens que se recuperam
após retries com backoff, uma que esgota as tentativas e vai para a DLQ e uma
entrega duplicada ignorada pela idempotência.

## Rodando com RabbitMQ de verdade

```bash
docker compose up -d            # broker + consumer
docker compose run --rm producer produce --count 20
docker compose logs -f consumer # acompanhe retries, DLQ e dedup
```

O console de gestão do RabbitMQ fica em http://localhost:15672 (guest/guest) —
dá para ver as mensagens esperando nas filas de retry e acumulando na DLQ.

## Os padrões, em uma frase cada

- **Ack explícito** — a mensagem só sai da fila depois que o consumidor
  confirma o processamento; se o processo cair, o broker reentrega.
- **Retry com backoff (TTL + DLX)** — em vez de martelar um downstream doente,
  a mensagem espera numa fila sem consumidor (5s, 15s, 60s) até o TTL vencer e
  o dead-letter exchange devolvê-la à fila de trabalho.
- **Dead-letter queue (parking lot)** — esgotadas as tentativas, a mensagem
  estaciona numa fila de análise em vez de se perder ou travar o fluxo.
- **Consumidor idempotente** — entrega at-least-once implica duplicatas; o
  dedup por `message_id` garante efeito único (em produção, Redis ou tabela
  com chave única no lugar do set em memória).

## Configuração

| Variável | Default | Para quê |
|---|---|---|
| `AMQP_URL` | `amqp://guest:guest@localhost:5672/%2F` | endereço do broker |
| `RETRY_DELAYS` | `5,15,60` | espera de cada retentativa; o tamanho da lista define o máximo de tentativas |

## Testes

```bash
pytest                                   # unitários (não precisam de broker)
AMQP_URL=... RETRY_DELAYS=1,1 pytest tests/test_integration_rabbit.py
```

O CI roda os dois: os unitários cobrem a política de decisão (retry, DLQ,
idempotência) como função pura, e o job de integração sobe um RabbitMQ como
service container e verifica o fluxo de ponta a ponta — inclusive a mensagem
condenada chegando à DLQ.

## Uma decisão que vale comentário

A política de resiliência (quando fazer retry, quando mandar para a DLQ,
como deduplicar) está em `core.py` como função pura — sem pika, sem
RabbitMQ, sem nenhuma dependência de broker. O `rabbit.py` é a cola que
conecta o resultado dessa função ao mundo real.

O motivo é testabilidade: o caminho mais importante do sistema — "mensagem
que falha 3 vezes vai para a DLQ" — pode ser verificado em milissegundos,
sem Docker, sem sleep, sem flakiness. Quando o teste de integração com
RabbitMQ falha, você sabe que o problema é de topologia ou configuração,
não da lógica de decisão.

## Licença

[MIT](LICENSE)
