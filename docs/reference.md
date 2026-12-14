# Referência

Dataset, organização do repositório, o monitor de latência avulso e notas diversas.

Voltar para o [README](../README.md).

## Dataset

As demos rodam contra duas coleções, ambas garantidas pelo `scripts/reset_demo.py`
(que chama o `backend/seed_data.py`):

| Coleção | Documentos (completo) | Descrição |
|---|---|---|
| `produtos` | ~5.000.000 | Produtos de e-commerce: preço, categoria, estoque, avaliações |
| `avaliacoes` | ~1.000.000 | Avaliações de produtos ligadas por `produto_id` |

O seed é idempotente: cada documento tem chave natural determinística (`produto_id`
via uuid5; `_id = "seed-av-<n>"` nas avaliações) e é gravado por upsert, então
reexecutar não duplica nada. Ele também garante os índices de que as demos dependem.
A execução padrão (100 mil/20 mil) é suficiente para exercitar todos os módulos.
Use `--full` para reproduzir o dataset em larga escala.

`produtos`/`avaliacoes` podem ser compartilhadas com outra PoV no mesmo banco (no
cluster de demo, o marketplace de busca usa `POC.produtos` com índice Atlas Search
próprio). Por isso nem o seed nem o reset dropam essas coleções, e o módulo 01 só
remove índices que ele mesmo criou (prefixo `demo01_`).

### Reset

```bash
# banco de teste (recomendado para ensaio e testes que escrevem)
MONGO_DB=showcase_poc_test STREAMING_DB=showcase_pix_test GEO_DB=showcase_geo_test backend/venv/bin/python scripts/reset_demo.py
# sem a flag, STREAMING_DB/GEO_DB precisam ser showcase_*_test (a limpeza dropa coleções; geo_test é do geo-showcase)
# sem a flag, MONGO_DB/STREAMING_DB/GEO_DB precisam ser showcase_*_test
# com a flag, só os nomes do arquivo backend/.env (ou POC/pix/geo); override exportado no shell é recusado
# banco da demo: exige consentimento explícito e nunca durante uma apresentação
ALLOW_DEMO_DB_WRITE=1 backend/venv/bin/python scripts/reset_demo.py
# só verifica (usado pelo overview)
backend/venv/bin/python scripts/reset_demo.py --check
```

O reset dropa as coleções que só os módulos criam (`schema_demo`, `transacoes_cs_demo`,
`*_demo` das transações, `bench_*`, `tese_probe*`, `_monitor_heartbeat`), remove os
índices `demo01_*`, garante dados e índices B-tree e limpa a rodada de streaming
(`cleanup-streaming-data.py`). Não mexe em Online Archive, tier nem stream processors.

## Estrutura do projeto

O `ARCHITECTURE.md` tem o diagrama completo do caminho da requisição e uma tabela de
responsabilidades por arquivo. A versão curta:

```
.
├── bin/overview                 # Um comando: ambiente cloud + backend + frontend
├── scripts/
│   ├── ambiente.sh              # preflight + ASP/Kafka; cluster intocado
│   ├── prepare-demo.sh          # roda reset_demo.py + --check antes da demo
│   ├── reset_demo.py            # reset único e idempotente (guarda ALLOW_DEMO_DB_WRITE)
│   ├── cleanup-streaming-data.py # Remoção com escopo das coleções geradas pelo PIX
│   ├── kafka-local.sh           # Kafka nativo (KRaft) + Connect + plugin do Mongo
│   ├── setup-kafka-connector.sh # Registra o source connector
│   ├── setup-asp.js             # Cria o stream processor de janelas (mongosh)
│   ├── setup-asp-geo.js         # Cria o stream processor de risco geográfico (mongosh)
│   ├── capture_replay.py        # grava o fallback de replay do módulo 07
│   └── lib/expand_srv.py        # Reescreve a URI SRV para o connector pular o DNS
├── docs/
├── backend/
│   ├── main.py                  # App FastAPI, CORS, health, /preflight, /stats
│   ├── database.py              # MongoClient, timeouts e prontidão
│   ├── security.py              # Guarda de mutação e cabeçalhos defensivos
│   ├── settings.py              # Configuração centralizada de ambiente
│   ├── requirements.txt
│   ├── .env.example             # Template de ambiente (copie para .env)
│   ├── routers/
│   │   ├── reindexacao.py       # Gestão de índices online
│   │   ├── hot_cold.py          # Online Archive (Atlas Admin API)
│   │   ├── aggregations.py      # Demos de aggregation pipeline
│   │   ├── schema_validation.py # Demo de JSON Schema com collMod
│   │   ├── change_streams.py    # Observador de change stream
│   │   ├── transactions.py      # Transações ACID multi-documento
│   │   ├── streaming/           # pacote: gerador + Change Streams / Kafka / ASP (SSE), um módulo por assunto
│   │   ├── replay.py            # fallback gravado do módulo 07
│   │   └── tese.py              # /tese/medir: uma operação medida por capacidade
│   ├── data/                    # municipios.json (canal cartão) e replay_streaming.json
│   └── tests/                   # pytest; não exige cluster ao vivo
├── frontend/
│   ├── src/
│   │   ├── App.jsx              # Casca, seletor compacto, roteamento por hash
│   │   ├── index.css            # Tokens de design e estilos base
│   │   ├── hooks/useApi.js      # Wrapper de fetch
│   │   ├── components/          # QueryBlock, Limites
│   │   └── pages/               # Um componente por módulo
│   └── vite.config.js           # Faz proxy de /api para :8002
└── docs/screenshots/
```

## Live Monitor (opcional)

O `scripts/live_monitor.py` imprime a latência de leitura e escrita contra o cluster, ao vivo, em um
terminal. Rode-o em uma segunda janela enquanto o módulo de reindexação online constrói um
índice: a linha de latência simplesmente continua, que é justamente a alegação sobre construção
de índice em rolling, visível em vez de apenas afirmada.

```bash
python scripts/live_monitor.py
```

## Variáveis de ambiente (`backend/.env`, a partir de `backend/.env.example`)

Credenciais só em `backend/.env` (gitignored); o frontend só vê `VITE_DEMO_API_TOKEN`. A env do streaming é lida em
`backend/routers/streaming/config.py` (e em `scripts/setup-asp*.js`/`scripts/ambiente.sh`), não em `backend/settings.py`.

- Conexão: `MONGO_URI`, `MONGO_DB` (padrão `POC`), `MONGO_TIMEOUT_MS` (8000).
- Admin API (Online Archive M10+, failover, métricas de CPU): `ATLAS_PUBLIC_KEY`, `ATLAS_PRIVATE_KEY`, `ATLAS_PROJECT_ID`,
  `ATLAS_CLUSTER`. `ATLAS_TIER_INICIAL`/`ATLAS_MIN_TIER` existem no `.env.example`, mas nenhum código os lê.
- Segurança: `DEMO_ADMIN_TOKEN` (mutação fora do loopback; espelhar em `frontend/.env` como `VITE_DEMO_API_TOKEN`),
  `ALLOWED_ORIGINS` (`http://localhost:5174,http://127.0.0.1:5174`), `MAX_REQUEST_BYTES` (1 MiB).
  `VITE_API_PROXY_TARGET` aponta o proxy do Vite para outro backend.
- Streaming: `STREAMING_DB` (`pix`), `GEO_DB` (`geo`), `KAFKA_BROKERS` (padrão do código `localhost:19092`, herança do
  Redpanda; o broker de `scripts/kafka-local.sh` escuta em `localhost:9092`), `CONNECT_URL` (`http://localhost:8083`),
  `CONNECT_CONNECTOR_NAME` (`atlas-pix-source`), `KAFKA_CONSUMER_GROUP` (`showcase-pix-observer`), `STREAMING_AO_VIVO` (`0`).
- ASP: `ASP_ENABLED` (`false`), `ASP_CONNECTION_STRING`, `ASP_CONNECTION_NAME` (`atlasCluster`), `ASP_PROCESSOR_NAME`
  (`pixJanelas5s`), `ASP_GEO_PROCESSOR_NAME` (`geoSinais30s`), `ASP_TIER` (`SP10`, medido; não provisione SP30 por nota antiga).
- Ajustes do gerador: `STREAMING_MODO_ESCRITA` (`individual`), `STREAMING_DEMO_TPS_INDIVIDUAL` (2.000),
  `STREAMING_DEMO_TPS` (8.000, lote), `STREAMING_DEMO_DURATION_S` (30), `STREAMING_CS_PARTICOES` (4),
  `STREAMING_CS_CHECKPOINT_MAX_S` (600; checkpoint mais velho é descartado ao subir o worker e os eventos do intervalo são
  pulados; 0 desliga), `STREAMING_ESCRITA_TIMEOUT_MS` (15.000), `STREAMING_TTL_SEGUNDOS` (300), `STREAMING_DROP_ACIMA_DE`
  (25.000), `STREAMING_CONCEPT_TPS` (200), `STREAMING_PERFIL_VALORES` (`varejo`), `STREAMING_CARTAO_PCT` (18; 0 = só PIX),
  `STREAMING_SINAL_KMH` (900), `STREAMING_SINAL_MIN_KM` (200), `STREAMING_SINAL_MIN_MIN` (1).
- 2.000 TPS individual é o último alvo entregue por inteiro com pós-commit < 35 ms; o teto da API (15.000 TPS) não é
  alegação de capacidade (ver `docs/setup-streaming.md`).
- `bin/overview`: `OVERVIEW_AUTO_DOWN_MIN` (45; 0 desliga o `down` automático).

## Notas

- Change Streams exigem replica set ou cluster shardado (todo cluster Atlas atende, incluindo os tiers gratuito/Flex, com limite de 5 e 10 change streams respectivamente). Fontes e data de cada nota de versão/tier: `docs/status-de-produto.md`.
- Transações ACID exigem MongoDB 4.0 ou superior em um replica set.
- O Online Archive (tiering quente/frio) exige um cluster dedicado (M10+).
- A busca (módulo 08) usa MongoDB Search, disponível em todo cluster Atlas; Free aceita até 3 índices de busca e Flex até 10.
- O módulo de tiering quente/frio chama a Atlas Admin API, então `ATLAS_PUBLIC_KEY`,
  `ATLAS_PRIVATE_KEY`, `ATLAS_PROJECT_ID` e `ATLAS_CLUSTER` precisam estar definidos.
- Vários endpoints são deliberadamente destrutivos. Aponte isto apenas para um cluster
  de demonstração descartável.
- O `backend/.env` está no gitignore. Nunca commite credenciais reais.
- Testes: `pip install -r backend/requirements-dev.txt && pytest` (unitários e
  adversariais, com Mongo stubado — não é preciso cluster). Lint com `ruff check backend`.
- Testes live (opt-in, só bancos próprios `showcase_*_test`, depois do `reset_demo.py` nos mesmos bancos). O reset do streaming apaga `<GEO_DB>.sinais_ao_vivo` inteiro, então um `geo_test` de outra PoV é recusado:
  `LIVE_TESTS=1 MONGO_DB=showcase_poc_test STREAMING_DB=showcase_pix_test GEO_DB=showcase_geo_test backend/venv/bin/python -m pytest -m live backend/tests/live`.
  Sobem um backend próprio numa porta livre (ASP desligado, Kafka numa porta morta) e exercitam 00–08.
- Frontend: `(cd frontend && node --test tests/*.test.mjs)`.
- O GitHub Actions compila as duas aplicações, roda testes/lint (incluindo `node --test`) e audita as dependências.


## Revisão de apresentação — setembro de 2026

A tela prioriza operação, consulta e resultado. Hot/Cold distingue estimativas por
amostragem, prévia por data no cluster e configuração real de Online Archive. A prévia
não acessa o endpoint federado. As abas de índices, agregação, schema, eventos,
transações e streaming mantêm suas operações, com afirmações limitadas à evidência:
leituras amostradas não comprovam ausência de bloqueios; a soma em centavos não detecta mutações que se compensam, por isso o digest compara o conteúdo canônico de cada documento (valor, não tipo BSON);
o custo de uma transação inclui rede e servidor. A tese continua sendo convergência
funcional.

O módulo de consultas geoespaciais (antigo 08) saiu em 2026-09-11 para o repositório
[`mongodb-atlas-geo-showcase`](https://github.com/adrianofratelli-glitch/mongodb-atlas-geo-showcase),
com o mapa, os cinco operadores e o dataset.

Referências usadas para revisar os limites:
- [Aggregation pipeline limits](https://www.mongodb.com/docs/manual/core/aggregation-pipeline-limits/)
- [Validation level](https://www.mongodb.com/docs/manual/core/schema-validation/specify-validation-level/)
- [Change streams](https://www.mongodb.com/docs/manual/changeStreams/)
