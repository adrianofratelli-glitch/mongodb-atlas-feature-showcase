# Changelog

## Unreleased

- Segurança: piso do `pypdf` (dependência transitiva) sobe para 7.2.
- Remove código sem uso: `_digest_de` (digest legado). Sem mudança de comportamento.
- Module 04 on a phone: the validation status bar wraps instead of pushing the page 188 px wider than a 360 px screen.
- Refactor: the package `__init__` files from the earlier splits resolve names through the package's own submodules (`self.__dict__`) instead of `sys.modules`, so a re-import elsewhere (as tests do) cannot mix the state of two copies. No behaviour change.
- Break-testing against the live cluster (test failover, fault injection during a run, double clicks) found and fixed these:
  - Module 07 generator: during a primary election one write worker died with an error that is not a `PyMongoError`; `asyncio.gather` propagated it, the run reported `running: false`, and the other ~40 workers kept writing with nothing able to stop them (measured: ~110 writes/s after the scheduled end, survived *Stop* and *Reset* until a backend restart). Workers now absorb any write error, every exit of the run cancels all of them, and a run that ends with an error is logged.
  - Module 07 Kafka column: the batch of 1,000 invalid events writes a numeric `endToEndId`, which the connector delivers as `{"$numberLong": ...}`. Used as a dict key it killed the consumer, and because the committed offset pointed at that message every restart died on it again (a poison pill: the column stayed dead). `endToEndId` keys now go through `digest.chave_e2e` (text as is; other types by their canonical form, the same key in BSON and in the connector's JSON, on both the consumer side and the source digest), and a message that fails processing is logged and skipped instead of stopping the consumer. A cancel that lands during `consumer.start()` (double click on *Restart consumer*) now stops the consumer instead of leaking it.
  - Module 07 reconciliation: a mix of numeric and text ids broke the digest sort (500 every 3 s), and the per-document source read timing out during the election also returned 500. The source digest now reports `digest_estado: "indisponivel"` and retries on the next poll; any other Atlas error on `/streaming/reconciliacao` answers 503.
  - Module 07 *Play* and module 05 *Start simulation*: two clicks in the same instant ran the action twice. In 07 the two `/streaming/reset` calls raced to stop the ASP processor, one got 409 and the run started without its Change Streams and Kafka feeds. In 05 the second `/change-streams/start` answered `already_watching` before the collection was recreated, the demo inserts created it without pre/post images and the first call failed with 500. `/streaming/reset` and `/change-streams/start` are now serialized on the server (the collection option is enabled with `collMod` if it was recreated meanwhile), and *Play*, *Start simulation* and the module 04 steps ignore a click while one is in flight.

- Module 07 frontend: `pages/Streaming.jsx` (1,388 lines, one component) became `pages/streaming/`: the session state and handlers moved verbatim to `useSessaoStreaming.jsx`, the small shared pieces (`useSse`, `Stat`, `Sparkline`...) to `comum.jsx`, and each block of the screen to its own section component (`Cenario`, `Gerador`, `ImpactoBancario`, the three columns, `Integridade`, `ReferenciaTecnica`); none over 460 lines. The rendered page is unchanged: the live-mode DOM hashes the same before and after (digits normalized), replay too, oxlint with `no-undef` is clean.
- Module 07 backend: `routers/streaming.py` (4,297 lines) became the package `routers/streaming/`, one module per subject (config, conexao, sintetico, comum, metricas, digest, rastreio, gerador, diagnostico, limpeza, changestream, kafka, atlas_admin, falhas, asp, conferencia; none over 800 lines). Behavior is unchanged: the code moved verbatim, the OpenAPI document is byte-identical, `main.py` still imports `routers.streaming`. A name owned by one module is read by the others as `module.NAME`, so a test that patches the owner reaches every caller; patching the package itself raises `AttributeError` naming the owner (`tests/test_streaming_pacote.py`).
- Module 08 · Busca: MongoDB Search over `produtos` with its own index `showcase_busca` (static mapping), fuzzy `text`, an in-stock `equals` filter and `$searchMeta` facets. `$search` only runs when `$listSearchIndexes` reports the index queryable; otherwise the API answers `executado: false` with the index state and returns the pipelines as `pipeline_nao_executado`. The module never touches another index (the demo database also holds another PoV's `produtos_search`). Optional preflight check `busca_indice`; thesis lists search among the capabilities. Vector Search stays out ([ADR 0002](docs/adr/0002-modulo-busca-sem-vector.md)).
- Module 07: a Change Streams checkpoint older than `STREAMING_CS_CHECKPOINT_MAX_S` (default 600 s, 0 disables) is discarded when the worker starts. Found live on 2026-11-13: after a backend restart the worker resumed from an ~18 h old token, every `getMore` scanned that stretch of the oplog past the 16 s socket timeout, and column 1 stayed at zero events while the live test failed (also on `main`). The discard is reported in `/streaming/changestream/status`.
- Product status: every version and GA/Preview claim is sourced and dated in `docs/status-de-produto.md`. `validationLevel: "constraint"` is confirmed as introduced in 9.0 with no Preview label; the "since 4.2" (hybrid index builds) and "5.2+" (`$topN`) annotations are no longer in the current manual, so they left the UI and are marked "to be confirmed".
- Module 07: stopping the generator no longer undercounts. An individual write that was in flight when *Stop* cancelled the workers was confirmed by Atlas but never counted (measured: 87 on screen, 92 in the collection). Each write now runs as a shielded task that `stop` waits for, so *Inserted* equals the source count. The wait is bounded: the async client has a write timeout (`STREAMING_ESCRITA_TIMEOUT_MS`, default 15 s), and writes still pending after it are logged and reported as `escritas_pendentes_no_stop` instead of hanging *Stop* and `/streaming/reset`.
- Module 05: a delete event shows the removed document from the pre-image (`fullDocumentBeforeChange`) instead of an empty line. BRL amounts use the pt-BR format (`R$ 17.429,60`) in every module: `backend/formato.py::brl` on the API side, `fmtReais`/`fmtBRL` from `frontend/src/lib/formato.js` in the UI.
- Database guard: without `ALLOW_DEMO_DB_WRITE=1`, `reset_demo.py` and `cleanup-streaming-data.py` (now guarded on its own, previously none) refuse a `STREAMING_DB`/`GEO_DB` outside `showcase_*_test`; `bin/overview` passes the flag for the demo databases it owns. The flag only authorizes the names read from the `backend/.env` file (or the `pix`/`geo` defaults): a `GEO_DB=geo_test` exported in the shell is refused. `MONGO_DB` follows the same rule (`showcase_*_test`, or with the flag the `backend/.env` name, default `POC`), and the flagged cleanup of the demo uses the `MONGO_URI` from `backend/.env`.
- Live tests: `backend/tests/live/` exercises modules 00–07 over HTTP against `*_test` databases, opt-in with `LIVE_TESTS=1`, only on this PoV's own `showcase_*_test` databases ([ADR 0001](docs/adr/0001-testes-live-opt-in.md)).
- Frontend: pure formatters moved to `src/lib/formato.js` with tests; `useApi` tests; `node --test` now runs in CI.

- Reorganização: `live_monitor.py` saiu da raiz para `scripts/`.
- Atualiza dependências compatíveis e pisos de segurança; alinha metadados de versão entre aplicação e frontend.

## 1.2.0 (2026-10-09)

- Streaming reconciliation now compares a **per-document content digest** (SHA-256 of a canonical form of every field, aggregated in `endToEndId` order) between the source, Change Streams, and Kafka. The previous checks (count, cents sum, XOR of ids) accepted compensating mutations such as [10, 20] → [11, 19]. The Change Streams cursor now carries the full document. README and UI state exactly what is verified and what is not.
- `scripts/kafka-local.sh` no longer calls `brew services`: broker and Connect run as processes of the PoV (`KAFKA_RUN_DIR`, KRaft controller on 19093) and `down` stops only what the script started.
- `bin/overview` (live mode) checks the external prerequisites first and stops with an actionable message pointing to `--replay` / `./start.sh`.
- Module 07 no longer scrolls horizontally at 360 px.
- `AGENTS.md`/`CLAUDE.md` aligned with the seven modules and the standalone geo repository; no reference to a missing `docs/SESSION_HANDOFF.md`.

## 1.1.1 (2026-10-06)

- `reset_demo.py`/`seed_data.py` no longer abort when a shared collection already has `produto_id_1` without `unique` (created by another PoV); found on the first reset of the real demo database.

## 1.1.0 (2026-10-06)

- Thesis page measures one real operation per capability through the same client (`POST /tese/medir`, p50/max with evidence) and no longer claims eight modules.
- `seed_data.py` is idempotent (deterministic upserts) and refuses non-`_test` databases without `ALLOW_DEMO_DB_WRITE=1`; new single reset `scripts/reset_demo.py` (`--check` for the launcher).
- `prepare-demo.sh` and `ambiente.sh up` no longer call the removed geo seed (they aborted `overview up`).
- Module 01 only drops indexes it created (`demo01_` prefix); module 02 only removes Online Archive rules of the demo database. Both previously reached data of other PoVs sharing the cluster.
- Empty or unreachable database is explained in the UI; the transaction demo no longer reports a rollback when there is simply no data; the archive list no longer hangs on "Carregando...".
- Benchmark and thesis measurements reject concurrent runs (409); `run_id` is validated.
- Adversarial test suite (`backend/tests/test_endpoints_adversarial.py`).
- Removed unused `DemoFlow` component and leftover geo CSS/env entries.
- Dependencies: pymongo 4.18.2 (4 advisories), source-map-js (npm high).
- UI: layout MongoDB 2026 "Dark Stage v4" (tokens mais escuros, Special Gothic / Source Code Pro locais, motivos de escada e grade, movimento escalonado).

## 1.0.0 (2026-09-30)

First public release.

- Repository rebuilt with a clean, single-commit history.
- English README and repository description, with screenshots captured against a real Atlas cluster.
- MIT license.
- Internal notes, presentation decks, test-output snapshots, and tooling configuration removed from the repository.
