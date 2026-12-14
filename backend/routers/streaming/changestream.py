"""Change Streams: workers particionados e rotas /changestream*."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pymongo.errors import OperationFailure, PyMongoError

from . import comum, conexao, config, metricas, rastreio

logger = logging.getLogger("showcase.streaming")
router = APIRouter()

# ---------------------------------------------------------------------------
# COLUNA 1 — Change Streams
# ---------------------------------------------------------------------------
CHANGE_STREAM_HISTORY_LOST_CODES = {286}


def _resume_token_invalido(exc: PyMongoError) -> bool:
    """Só abandona checkpoint quando o servidor confirma perda do histórico."""
    return isinstance(exc, OperationFailure) and exc.code in CHANGE_STREAM_HISTORY_LOST_CODES


class ChangeStreamWorker:
    """
    UM cursor de collection.watch() por PARTIÇÃO, cada um na sua thread,
    publicando no mesmo hub SSE.

    Um cursor sozinho satura por volta de 5.000 eventos/s (medido contra este
    cluster): acima disso ele fica para trás e a latência cresce sem parar —
    18 s a 8.000 TPS, 50 s a 10.000. Escalar o cluster não resolve, porque o
    gargalo é o consumidor, não a escrita: o mesmo M20 aceitou ~14.000
    inserts/s. A saída é a mesma de produção — particionar o consumo e ter um
    consumidor por partição. Cada worker filtra `particao` no próprio pipeline
    do cursor, então o Atlas só entrega a fatia daquele consumidor.

    Cada partição carrega o SEU resume token. O botão "Derrubar e retomar"
    derruba todas e cada uma volta pelo seu próprio token — os eventos com ts
    anterior à reabertura entram marcados como recuperados.
    """

    # $project no próprio cursor: descarta os metadados do evento (ns,
    # documentKey, clusterTime) e mantém o _id do evento (resume token) e o
    # documento completo, que a reconciliação de conteúdo precisa.
    PIPELINE = [
        {"$match": {"operationType": "insert"}},
        # O documento inteiro, não um recorte: a reconciliação confere um hash
        # do conteúdo de cada documento contra a fonte, e um recorte de campos
        # faria a conferência cobrir só o recorte.
        {"$project": {"_id": 1, "fullDocument": 1}},
    ]

    def __init__(self, particao: int = 0, particoes: int = 1) -> None:
        self.particao = particao
        self.particoes = particoes
        self.active = False
        self.thread = None
        self.token: dict | None = None
        self.events = 0
        self.recovered = 0
        self.ultimo_e2e: str | None = None
        self.reopen_at: datetime | None = None
        self._drop_requested = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._ultimo_feed = 0.0
        self._ultima_metrica = 0.0
        self._ultimo_checkpoint = 0.0
        self._checkpoint_carregado = False
        self.checkpoint_descartado_idade_s: float | None = None
        # At-least-once significa que o MESMO evento pode chegar duas vezes
        # (retomada a partir de um token anterior, por exemplo). Aqui a gente
        # MEDE em vez de afirmar: janela limitada dos últimos ids vistos.
        self.duplicados = 0
        self._vistos: deque[str] = deque(maxlen=200_000)
        self._vistos_set: set[str] = set()

    def pipeline(self) -> list[dict[str, Any]]:
        if self.particoes <= 1:
            return self.PIPELINE
        filtro = {"$match": {"operationType": "insert", "fullDocument.particao": self.particao}}
        return [filtro, *self.PIPELINE[1:]]

    # A 3000+ eventos/s não dá para empurrar cada evento para o browser — a aba
    # morre. O feed vira uma AMOSTRA (rotulada como tal na UI); os contadores e
    # os percentis continuam cobrindo 100% dos eventos, medidos no worker.
    def reset_counters(self) -> None:
        # O resume token é preservado de propósito: o cursor continua aberto
        # durante o Reset, e zerar o token aqui faria a próxima reabertura
        # perder a continuidade que o botão "Derrubar e retomar" demonstra.
        self.events = 0
        self.recovered = 0
        self.duplicados = 0
        self.reopen_at = None
        self._vistos.clear()
        self._vistos_set.clear()
        metricas.meter_cs.reset()

    def ensure_started(self, loop: asyncio.AbstractEventLoop) -> None:
        if self.active:
            return
        if not self._checkpoint_carregado:
            self._load_checkpoint()
        self._loop = loop
        self.active = True
        self.thread = threading.Thread(target=self._run, daemon=True, name=f"streaming-cs-{self.particao}")
        self.thread.start()

    def stop(self) -> None:
        self.active = False

    def request_drop(self) -> None:
        if not self.active:
            raise HTTPException(status_code=409, detail="Change stream não está aberto.")
        self._drop_requested = True

    @property
    def checkpoint_id(self) -> str:
        return f"change-stream-partition-{self.particao}"

    def _load_checkpoint(self) -> None:
        try:
            saved = conexao.sdb[config.COL_CHECKPOINTS].find_one({"_id": self.checkpoint_id})
            idade = comum._idade_checkpoint_s(saved)
            if idade is not None and config.CS_CHECKPOINT_MAX_S and idade > config.CS_CHECKPOINT_MAX_S:
                # Sem isso o worker subia num token de horas atrás e nunca alcançava o presente.
                logger.warning("Partição %d: checkpoint com %.0f s descartado (máximo %d s); abrindo do agora",
                               self.particao, idade, config.CS_CHECKPOINT_MAX_S)
                self.checkpoint_descartado_idade_s = round(idade, 1)
                conexao.sdb[config.COL_CHECKPOINTS].delete_one({"_id": self.checkpoint_id})
                saved = None
            self.token = saved.get("resume_token") if saved else None
        except PyMongoError:
            logger.exception("Falha ao carregar checkpoint da partição %d", self.particao)
        finally:
            self._checkpoint_carregado = True

    def _persist_checkpoint(self, force: bool = False) -> None:
        if not self.token:
            return
        agora = time.monotonic()
        if not force and agora - self._ultimo_checkpoint < 0.5:
            return
        try:
            conexao.sdb[config.COL_CHECKPOINTS].replace_one(
                {"_id": self.checkpoint_id},
                {
                    "_id": self.checkpoint_id,
                    "resume_token": self.token,
                    "updated_at": comum._now(),
                },
                upsert=True,
            )
            self._ultimo_checkpoint = agora
        except PyMongoError:
            # Um checkpoint anterior provoca reentrega, não perda. O consumidor
            # idempotente continua sendo a última linha de defesa.
            logger.exception("Falha ao persistir checkpoint da partição %d", self.particao)

    def discard_checkpoint(self) -> None:
        self.token = None
        self._checkpoint_carregado = True
        try:
            conexao.sdb[config.COL_CHECKPOINTS].delete_one({"_id": self.checkpoint_id})
        except PyMongoError:
            logger.exception("Falha ao remover checkpoint da partição %d", self.particao)

    def _publish(self, payload: dict[str, Any]) -> None:
        if self._loop:
            metricas.hub_cs.publish_threadsafe(self._loop, payload)

    def _run(self) -> None:
        while self.active:
            try:
                # Iteração bloqueante + batch grande: com try_next() em laço
                # apertado cada poll vazio custa um round-trip ao Atlas e o
                # consumidor empaca em ~170 eventos/s — abaixo do pico do
                # cenário. Iterando o cursor, o servidor entrega lotes e a
                # mesma thread acompanha milhares de eventos por segundo.
                # max_await_time_ms limita quanto o laço demora a perceber o
                # pedido de "derrubar e retomar" quando o fluxo está parado.
                # Sem full_document="updateLookup": o pipeline só casa inserts, e
                # em insert o documento já vem no próprio evento do oplog.
                kwargs: dict[str, Any] = {
                    "max_await_time_ms": 500,
                    "batch_size": 2_000,
                }
                if self.token:
                    kwargs["resume_after"] = self.token
                with conexao.sdb[config.COL_TX].watch(self.pipeline(), **kwargs) as stream:
                    self._publish({
                        "type": "aberto",
                        "particao": self.particao,
                        "retomado": bool(self.token),
                        "token": self.token_str(),
                        "eventos": cs_worker.events,
                    })
                    for change in stream:
                        self.token = change["_id"]
                        self._persist_checkpoint()
                        self._emit(change)
                        if not self.active or self._drop_requested:
                            break
            except PyMongoError as exc:
                if self.token is not None and _resume_token_invalido(exc):
                    logger.warning("Partição %d: token inválido (%s); reabrindo sem resume",
                                   self.particao, type(exc).__name__)
                    self.discard_checkpoint()
                    continue
                # Falha transitória mantém o último checkpoint. Reabrir sem ele
                # criaria uma janela silenciosa de perda.
                logger.warning("Change stream da partição %d falhou; retomando do checkpoint: %s",
                               self.particao, type(exc).__name__)
                self._publish({
                    "type": "erro",
                    "detalhe": f"{type(exc).__name__}: retomando do checkpoint persistido",
                })
                time.sleep(2)
                continue

            if self._drop_requested:
                self._drop_requested = False
                self._persist_checkpoint(force=True)
                self._publish({"type": "derrubado", "espera_s": 3, "token": self.token_str()})
                time.sleep(3)                      # gerador continua escrevendo
                self.reopen_at = comum._now()
        self._publish({"type": "encerrado", "eventos": self.events})

    def token_str(self) -> str | None:
        if not self.token:
            return None
        raw = self.token.get("_data", "")
        return f"{raw[:14]}…{raw[-6:]}" if len(raw) > 24 else raw

    def _emit(self, change: dict) -> None:
        doc = change.get("fullDocument") or {}
        ts = doc.get("ts")
        latency_ms = None
        recuperado = False
        if isinstance(ts, datetime):
            ts = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
            latency_ms = round((comum._now() - ts).total_seconds() * 1000, 1)
            recuperado = self.reopen_at is not None and ts < self.reopen_at
        self.events += 1
        if recuperado:
            self.recovered += 1

        e2e = doc.get("endToEndId")
        rastreio.run_tracker.record("change_streams", doc.get("run_id"), e2e, doc.get("valor"), doc=doc)
        if e2e:
            if e2e in self._vistos_set:
                self.duplicados += 1
            else:
                if len(self._vistos) == self._vistos.maxlen:
                    self._vistos_set.discard(self._vistos[0])
                self._vistos.append(e2e)
                self._vistos_set.add(e2e)
        self.ultimo_e2e = e2e                # alimenta a sonda de leitura

        metricas.meter_cs.record(latency_ms)          # 100% dos eventos entram nos percentis

        agora = time.monotonic()
        # Um evento recuperado nunca é suprimido: é a prova do "derrubar e retomar".
        if recuperado or agora - self._ultimo_feed >= config.FEED_INTERVALO_S:
            self._ultimo_feed = agora
            self._publish({
                "type": "evento",
                "endToEndId": doc.get("endToEndId"),
                "uf": doc.get("uf"),
                "tipo": doc.get("tipo"),
                "valor": str(doc.get("valor")),
                "latency_ms": latency_ms,
                "recuperado": recuperado,
            })
        if agora - self._ultima_metrica >= config.METRICAS_INTERVALO_S:
            self._ultima_metrica = agora
            self._publish({
                "type": "metricas",
                "eventos": cs_worker.events,
                "recuperados": cs_worker.recovered,
                "duplicados": cs_worker.duplicados,
                "particoes": cs_worker.particoes,
                "token": self.token_str(),
                **metricas.meter_cs.snapshot(),
            })


class ChangeStreamCluster:
    """
    Conjunto de workers (um por partição) apresentado à API como um só
    consumidor: contadores somados, drop/resume coordenado.
    """

    def __init__(self, particoes: int) -> None:
        self.particoes = max(1, particoes)
        self.workers = [ChangeStreamWorker(i, self.particoes) for i in range(self.particoes)]

    @property
    def active(self) -> bool:
        return any(w.active for w in self.workers)

    @property
    def events(self) -> int:
        return sum(w.events for w in self.workers)

    @property
    def recovered(self) -> int:
        return sum(w.recovered for w in self.workers)

    @property
    def duplicados(self) -> int:
        return sum(w.duplicados for w in self.workers)

    def um_e2e_recente(self) -> str | None:
        """Um endToEndId visto há pouco, para a sonda de leitura consultar."""
        for w in self.workers:
            if w.ultimo_e2e:
                return w.ultimo_e2e
        return None

    def token_str(self) -> str | None:
        # O token exibido é o da partição 0; cada worker guarda o seu.
        return self.workers[0].token_str()

    def ensure_started(self, loop: asyncio.AbstractEventLoop) -> None:
        for w in self.workers:
            w.ensure_started(loop)

    def stop(self) -> None:
        for w in self.workers:
            w.stop()

    def reset_counters(self) -> None:
        for w in self.workers:
            w.reset_counters()
        metricas.meter_cs.reset()

    def request_drop(self) -> None:
        if not self.active:
            raise HTTPException(status_code=409, detail="Change stream não está aberto.")
        for w in self.workers:
            w.request_drop()

    def discard_checkpoints(self) -> None:
        for w in self.workers:
            w.discard_checkpoint()


cs_worker = ChangeStreamCluster(config.CS_PARTICOES)


@router.get("/changestream")
async def changestream_sse(request: Request):
    cs_worker.ensure_started(asyncio.get_running_loop())
    hello = {
        "type": "hello",
        "colecao": f"{config.STREAM_DB}.{config.COL_TX}",
        "eventos": cs_worker.events,
        "recuperados": cs_worker.recovered,
        "particoes": cs_worker.particoes,
        "token": cs_worker.token_str(),
    }
    return comum._sse_response(request, metricas.hub_cs, hello)


@router.post("/changestream/drop-resume")
async def changestream_drop_resume():
    cs_worker.request_drop()
    return {"derrubado": True, "espera_s": 3, "resume_after": cs_worker.token_str()}


@router.get("/changestream/status")
async def changestream_status():
    return {
        "aberto": cs_worker.active,
        "eventos": cs_worker.events,
        "recuperados": cs_worker.recovered,
        "duplicados": cs_worker.duplicados,
        "particoes": cs_worker.particoes,
        "token": cs_worker.token_str(),
        "checkpoint": f"{config.STREAM_DB}.{config.COL_CHECKPOINTS}",
        "checkpoint_persistente": True,
        "checkpoint_maximo_s": config.CS_CHECKPOINT_MAX_S,
        "checkpoints_descartados_por_idade": [
            {"particao": w.particao, "idade_s": w.checkpoint_descartado_idade_s}
            for w in cs_worker.workers if w.checkpoint_descartado_idade_s is not None
        ],
        **metricas.meter_cs.snapshot(),
    }
