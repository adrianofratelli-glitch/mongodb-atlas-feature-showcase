"""Atlas Stream Processing: status, watcher, DLQ e janelas."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from bson import Decimal128
from fastapi import APIRouter, HTTPException, Request
from pymongo.errors import BulkWriteError, DuplicateKeyError, PyMongoError

from . import comum, conexao, config, gerador, metricas, sintetico

logger = logging.getLogger("showcase.streaming")
router = APIRouter()

# ---------------------------------------------------------------------------
# COLUNA 3 — Atlas Stream Processing
# ---------------------------------------------------------------------------
ASP_PIPELINE_SNIPPET = """[
  { $source: { connectionName: __CONNECTION__, db: __DB__, coll: "transacoes",
               config: { fullDocument: "updateLookup" } } },
  { $match: { operationType: "insert" } },

  // documento malformado vai para a DLQ; o processor nao cai
  { $validate: { validator: { $jsonSchema: {
        bsonType: "object", required: ["fullDocument"], properties: {
          fullDocument: { bsonType: "object",
            required: ["endToEndId","run_id","valor","tipo","uf"], properties: {
              endToEndId: { bsonType: "string" }, run_id: { bsonType: "string" },
              valor: { bsonType: ["decimal","double","int","long"] },
              tipo: { enum: ["PIX"] }, uf: { bsonType: "string" } } } } } },
      validationAction: "dlq" } },

  { $tumblingWindow: {
      boundary: "eventTime",
      interval: { size: 5, unit: "second" },
      allowedLateness: { size: 2, unit: "second" },
      pipeline: [
        { $group: {
            _id: { run_id: "$fullDocument.run_id", uf: "$fullDocument.uf", tipo: "$fullDocument.tipo" },
            qtd:    { $count: {} },
            volume: { $sum: { $toDouble: "$fullDocument.valor" } },
            ticket: { $avg: { $toDouble: "$fullDocument.valor" } },
            alertas_valor_alto: { $sum: { $cond: [
              { $gte: [ { $toDouble: "$fullDocument.valor" }, 5000 ] }, 1, 0 ] } },
            maior_valor: { $max: { $toDouble: "$fullDocument.valor" } } } },
        { $set: { run_id: "$_id.run_id", uf: "$_id.uf", tipo: "$_id.tipo",
                  volume: { $round: ["$volume", 2] },
                  ticket: { $round: ["$ticket", 2] },
                  maior_valor: { $round: ["$maior_valor", 2] } } } ] } },

  // bordas oficiais da janela, estáveis mesmo com eventos atrasados
  { $set: { window_start: { $meta: "stream.window.start" },
            window_end:   { $meta: "stream.window.end" } } },

  // _id deterministico por (execucao, janela, uf, tipo) => $merge idempotente
  { $set: { _id: { $concat: [ "$run_id", "|", { $toString: "$window_start" }, "|", "$uf", "|", "$tipo" ] } } },
  { $merge: { into: { connectionName: __CONNECTION__, db: __DB__, coll: "metricas_janela" },
              whenMatched: "replace", whenNotMatched: "insert" } }
]""".replace("__CONNECTION__", json.dumps(config.ASP_CONNECTION_NAME)).replace("__DB__", json.dumps(config.STREAM_DB))


def _asp_reachable() -> tuple[bool, str, str | None]:
    """(configurado, detalhe, tier_real_do_processor)."""
    if not config.ASP_ENABLED:
        return False, "ASP_ENABLED=false", None
    if not config.ASP_CONNECTION_STRING:
        return False, "ASP_CONNECTION_STRING ausente", None
    from pymongo import MongoClient

    try:
        spi = MongoClient(config.ASP_CONNECTION_STRING, serverSelectionTimeoutMS=5000, connect=False)
        try:
            # Estado REAL do processor, direto da SPI — não basta a conexão abrir.
            resposta = spi.admin.command({"listStreamProcessors": 1})
            processors = resposta.get("streamProcessors", [])
            if not processors:
                return False, "SPI acessível, mas nenhum processor criado (rode scripts/setup-asp.js)", None
            processor = next((p for p in processors if p.get("name") == config.ASP_PROCESSOR_NAME), None)
            if processor is None:
                nomes = ", ".join(p.get("name", "?") for p in processors)
                return False, f"processor {config.ASP_PROCESSOR_NAME!r} não encontrado (existentes: {nomes})", None
            if processor.get("state") != "STARTED":
                return False, f"processor {config.ASP_PROCESSOR_NAME}={processor.get('state')}", None
            # Tier REAL em execução: o processor mantém o tier com que foi
            # iniciado, que pode diferir do default do workspace.
            tier = processor.get("effectiveTier") or processor.get("tier")
            return True, f"processor STARTED: {config.ASP_PROCESSOR_NAME}", tier
        finally:
            spi.close()
    except Exception as exc:  # noqa: BLE001 - SPI ausente é estado esperado da demo
        return False, f"SPI inacessível: {type(exc).__name__}", None


def _asp_runtime_stats() -> dict[str, Any]:
    """Métricas oficiais do processor; indisponibilidade não derruba a demo."""
    if not (config.ASP_ENABLED and config.ASP_CONNECTION_STRING):
        return {"disponivel": False}
    from pymongo import MongoClient

    try:
        spi = MongoClient(config.ASP_CONNECTION_STRING, serverSelectionTimeoutMS=5000, connect=False)
        try:
            resposta = spi.admin.command({
                "getStreamProcessorStats": config.ASP_PROCESSOR_NAME,
                "options": {"scale": 1, "verbose": True},
            })
        finally:
            spi.close()
    except PyMongoError as exc:
        logger.warning("Stats do ASP indisponíveis: %s", type(exc).__name__)
        return {"disponivel": False, "detalhe": type(exc).__name__}

    stats = resposta.get("stats") or {}
    operators = stats.get("operatorStats") or []
    max_memory = max((op.get("maxMemoryUsage") or 0 for op in operators), default=0)
    return {
        "disponivel": True,
        "input": stats.get("inputMessageCount"),
        "output": stats.get("outputMessageCount"),
        "dlq": stats.get("dlqMessageCount"),
        "lag_oplog_s": stats.get("changeStreamTimeDifferenceSecs"),
        "state_bytes": stats.get("stateSize"),
        "watermark": stats.get("watermark"),
        "max_memory_bytes": max_memory,
        "latencia": stats.get("latency"),
    }


def _asp_restart_from_checkpoint() -> dict[str, Any]:
    """Stop/start controlado: o start padrão retoma do último checkpoint."""
    if not (config.ASP_ENABLED and config.ASP_CONNECTION_STRING):
        raise RuntimeError("ASP não configurado")
    from pymongo import MongoClient

    spi = MongoClient(config.ASP_CONNECTION_STRING, serverSelectionTimeoutMS=8000)
    try:
        antes = spi.admin.command({"listStreamProcessors": 1})
        processor = next(
            (p for p in antes.get("streamProcessors", []) if p.get("name") == config.ASP_PROCESSOR_NAME),
            None,
        )
        if not processor:
            raise RuntimeError(f"processor {config.ASP_PROCESSOR_NAME} não encontrado")
        if processor.get("state") == "STARTED":
            spi.admin.command({"stopStreamProcessor": config.ASP_PROCESSOR_NAME})
            limite = time.monotonic() + 60
            while time.monotonic() < limite:
                atual = spi.admin.command({"listStreamProcessors": 1})
                state = next(
                    (p.get("state") for p in atual.get("streamProcessors", [])
                     if p.get("name") == config.ASP_PROCESSOR_NAME),
                    None,
                )
                if state == "STOPPED":
                    break
                time.sleep(1)
            else:
                raise RuntimeError("processor não chegou ao estado STOPPED")
        spi.admin.command({"startStreamProcessor": config.ASP_PROCESSOR_NAME})
        return {
            "reiniciado": True,
            "processor": config.ASP_PROCESSOR_NAME,
            "retomada": "checkpoint_gerenciado",
            "mensagem": "Processor reiniciado; o ASP retoma automaticamente do último checkpoint.",
        }
    finally:
        spi.close()


ASP_ATRASO_ALERTA_S = 30.0


def _asp_atraso_s() -> float | None:
    """
    Segundos entre a última janela FECHADA e agora.

    Depois de uma rajada o processor fica drenando backlog, e os percentis da
    coluna passam a medir a fila, não o regime — a tela chegava a mostrar
    p50 de 23 s. Com este número a UI diz "drenando backlog" em vez de exibir
    um percentil que não representa nada.
    """
    if not gerador.generator.running:
        return None
    doc = conexao.sdb[config.COL_WINDOWS].find_one({}, {"window_end": 1}, sort=[("window_end", -1)])
    if not doc or not isinstance(doc.get("window_end"), datetime):
        return None
    fim = doc["window_end"]
    fim = fim if fim.tzinfo else fim.replace(tzinfo=timezone.utc)
    return round((comum._now() - fim).total_seconds(), 1)


def _asp_totais() -> dict[str, Any]:
    """Soma real do que o processor já agregou — qtd e volume financeiro das janelas."""
    pipeline = [{"$group": {"_id": None, "qtd": {"$sum": "$qtd"}, "volume": {"$sum": "$volume"}}}]
    docs = list(conexao.sdb[config.COL_WINDOWS].aggregate(pipeline))
    if not docs:
        return {"transacoes_agregadas": 0, "volume_agregado": 0.0}
    return {
        "transacoes_agregadas": int(docs[0].get("qtd") or 0),
        "volume_agregado": round(float(docs[0].get("volume") or 0.0), 2),
    }


@router.get("/asp/status")
async def asp_status():
    ok, detalhe, tier = await asyncio.to_thread(_asp_reachable)
    janelas = await asyncio.to_thread(conexao.sdb[config.COL_WINDOWS].count_documents, {})
    dlq = await asyncio.to_thread(conexao.sdb[config.COL_DLQ].count_documents, {})
    totais = await asyncio.to_thread(_asp_totais)
    runtime = await asyncio.to_thread(_asp_runtime_stats) if ok else {"disponivel": False}
    atraso = await asyncio.to_thread(_asp_atraso_s) if ok else None
    return {
        "estado": "configurado" if ok else "nao_configurado",
        "detalhe": detalhe,
        "tier": tier,
        "atraso_s": atraso,
        "drenando_backlog": bool(atraso is not None and atraso > ASP_ATRASO_ALERTA_S),
        "atraso_alerta_s": ASP_ATRASO_ALERTA_S,
        **totais,
        "asp_enabled": config.ASP_ENABLED,
        "colecao_janelas": f"{config.STREAM_DB}.{config.COL_WINDOWS}",
        "colecao_dlq": f"{config.STREAM_DB}.{config.COL_DLQ}",
        "janelas": janelas,
        "dlq": dlq,
        "pipeline": ASP_PIPELINE_SNIPPET,
        "runtime": json.loads(json.dumps(runtime, default=str)),
    }


@router.post("/asp/restart-checkpoint")
async def asp_restart_checkpoint():
    try:
        return await asyncio.to_thread(_asp_restart_from_checkpoint)
    except (PyMongoError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=f"Não foi possível reiniciar o processor: {exc}") from exc


class AspWatcher:
    """
    O resultado do ASP chega na tela POR CHANGE STREAM: o processor faz $merge em
    pix.metricas_janela (e manda documento malformado para pix.dlq) e nós
    assistimos essas coleções com collection.watch(). É o fecho didático das três
    colunas — a coluna 3 é entregue pela mecânica da coluna 1.
    """

    def __init__(self) -> None:
        self.active = False
        self._loop: asyncio.AbstractEventLoop | None = None

    def ensure_started(self, loop: asyncio.AbstractEventLoop) -> None:
        if self.active:
            return
        self._loop = loop
        self.active = True
        for col, kind in ((config.COL_WINDOWS, "janela"), (config.COL_DLQ, "dlq")):
            threading.Thread(target=self._run, args=(col, kind), daemon=True, name=f"streaming-asp-{kind}").start()

    def _run(self, col: str, kind: str) -> None:
        pipeline = [{"$match": {"operationType": {"$in": ["insert", "replace", "update"]}}}]
        while self.active:
            try:
                with conexao.sdb[col].watch(pipeline, full_document="updateLookup", max_await_time_ms=400) as stream:
                    while self.active:
                        change = stream.try_next()
                        if change is None:
                            continue
                        doc = change.get("fullDocument") or {}
                        payload = {"type": kind, "recebido_em": comum._now().isoformat()}
                        if kind == "janela":
                            key = doc.get("_id") if isinstance(doc.get("_id"), dict) else {}
                            # Latência da janela: da última transação que entrou nela
                            # até o resultado agregado chegar aqui (fecho + $merge +
                            # change stream). É o custo real do caminho gerenciado.
                            fim = doc.get("window_end")
                            latency_ms = None
                            if isinstance(fim, datetime):
                                fim = fim if fim.tzinfo else fim.replace(tzinfo=timezone.utc)
                                latency_ms = round((comum._now() - fim).total_seconds() * 1000, 1)
                            metricas.meter_asp.record(latency_ms)
                            payload.update({
                                "run_id": doc.get("run_id") or key.get("run_id"),
                                "uf": doc.get("uf") or key.get("uf"),
                                "tipo": doc.get("tipo") or key.get("tipo"),
                                "qtd": doc.get("qtd"),
                                "volume": doc.get("volume"),
                                "ticket": doc.get("ticket"),
                                "alertas_valor_alto": doc.get("alertas_valor_alto", 0),
                                "maior_valor": doc.get("maior_valor"),
                                "window_start": doc.get("window_start"),
                                "window_end": doc.get("window_end"),
                                "latency_ms": latency_ms,
                                **metricas.meter_asp.snapshot(),
                            })
                        else:
                            payload.update({
                                "motivo": doc.get("errorMsg") or doc.get("motivo") or "documento rejeitado",
                                "documento": {k: str(v) for k, v in list(doc.items())[:8] if k != "_id"},
                            })
                        if self._loop:
                            metricas.hub_asp.publish_threadsafe(self._loop, payload)
            except PyMongoError as exc:
                logger.warning("Watcher ASP (%s) reiniciando: %s", col, type(exc).__name__)
                time.sleep(2)


asp_watcher = AspWatcher()


@router.get("/asp")
async def asp_sse(request: Request):
    asp_watcher.ensure_started(asyncio.get_running_loop())
    ultimas = await asyncio.to_thread(
        lambda: list(conexao.sdb[config.COL_WINDOWS].find({}, {"_id": 0}).sort("window_end", -1).limit(20))
    )
    hello = {
        "type": "hello",
        "colecao": f"{config.STREAM_DB}.{config.COL_WINDOWS}",
        "janelas_existentes": len(ultimas),
        "asp_enabled": config.ASP_ENABLED,
    }
    return comum._sse_response(request, metricas.hub_asp, hello)


# Defeitos realistas: cada um viola o validador de um jeito diferente, para a
# DLQ mostrar MOTIVOS distintos em vez de mil cópias do mesmo erro.
# Cada defeito viola o validador de um jeito diferente, para a DLQ mostrar
# MOTIVOS distintos. Nenhum deles pode colidir com o índice único: um
# endToEndId nulo passaria no $validate errado — e o índice só aceita UM null,
# então o segundo doc quebraria o insert em vez de chegar à DLQ.
DEFEITOS = [
    ("valor_nao_numerico", {"valor": "isto-nao-e-um-numero"}),
    ("tipo_fora_do_enum", {"tipo": "CRIPTO"}),
    ("uf_invalida", {"uf": None}),
    ("end_to_end_id_nao_texto", {"endToEndId": 0}),   # sobrescrito abaixo com um número único
]


def _doc_invalido(indice: int) -> dict[str, Any]:
    defeito, patch = DEFEITOS[indice % len(DEFEITOS)]
    doc = sintetico._new_transacao(gerador.generator.run_id or "teste-dlq")
    doc["endToEndId"] = f"INVALIDO-{defeito.upper()}-{uuid.uuid4().hex[:10].upper()}"
    doc["status"] = "malformado"
    doc["defeito"] = defeito
    doc.update(patch)
    if defeito == "end_to_end_id_nao_texto":
        # Número em vez de texto: viola o $type do validador e continua único.
        doc["endToEndId"] = random.randint(10**12, 10**13)
    return doc


@router.post("/asp/inject-invalid")
async def asp_inject_invalid(quantidade: int = 1):
    """
    Injeta documentos que violam o schema esperado.

    Um doc só prova o mecanismo; mil provam a OPERAÇÃO — que o processor não cai,
    que a DLQ acumula com motivo, e que dá para reprocessar depois.
    """
    ok, detalhe, _ = await asyncio.to_thread(_asp_reachable)
    if not ok:
        raise HTTPException(status_code=409, detail=f"Atlas Stream Processing não configurado ({detalhe}).")
    quantidade = max(1, min(quantidade, 5_000))
    docs = [_doc_invalido(i) for i in range(quantidade)]

    def _injeta() -> int:
        try:
            return len(conexao.sdb[config.COL_TX].insert_many(docs, ordered=False).inserted_ids)
        except BulkWriteError as erro:
            # Falha parcial é aceitável aqui: o que importa é o que chegou à DLQ.
            gravados = erro.details.get("nInserted", 0)
            logger.warning("Injeção parcial: %d de %d (%d erros)", gravados, quantidade,
                           len(erro.details.get("writeErrors", [])))
            return gravados

    gravados = await asyncio.to_thread(_injeta)
    return {
        "injetados": gravados,
        "solicitados": quantidade,
        "defeitos": sorted({d["defeito"] for d in docs}),
        "colecao_dlq": f"{config.STREAM_DB}.{config.COL_DLQ}",
    }


def _dlq_resumo() -> dict[str, Any]:
    """Agrupa a DLQ por motivo — é assim que se opera uma fila de rejeitados."""
    pipeline = [
        {"$group": {
            "_id": {"$ifNull": ["$errInfo.reason", "motivo não informado"]},
            "qtd": {"$sum": 1},
            "primeiro": {"$min": "$_stream_meta.source.ts"},
            "ultimo": {"$max": "$_stream_meta.source.ts"},
        }},
        {"$sort": {"qtd": -1}},
        {"$limit": 10},
    ]
    grupos = list(conexao.sdb[config.COL_DLQ].aggregate(pipeline))
    return {
        "total": conexao.sdb[config.COL_DLQ].count_documents({}),
        "por_motivo": [
            {"motivo": g["_id"], "qtd": g["qtd"],
             "primeiro": str(g.get("primeiro") or ""), "ultimo": str(g.get("ultimo") or "")}
            for g in grupos
        ],
    }


@router.get("/asp/dlq/resumo")
async def asp_dlq_resumo():
    return await asyncio.to_thread(_dlq_resumo)


def _reprocessa_dlq(limite: int) -> dict[str, Any]:
    """
    Reprocessa a DLQ: corrige o defeito conhecido e reinsere na coleção.

    É o que um job de reprocessamento faz na vida real — a DLQ não é um cemitério,
    é uma fila de retentativa. Cada documento volta com o MESMO endToEndId de
    origem (sem o prefixo INVALIDO-), então reprocessar duas vezes não duplica:
    o índice único barra. Idempotência por chave de negócio.
    """
    corrigidos = 0
    ja_existiam = 0
    falharam = 0
    sem_origem = 0
    remover: list[Any] = []

    for dlq_doc in conexao.sdb[config.COL_DLQ].find().limit(limite):
        # A DLQ do ASP guarda o evento de change stream inteiro em `doc`; o
        # documento original fica em doc.fullDocument.
        origem = (dlq_doc.get("doc") or {}).get("fullDocument") or dlq_doc.get("fullDocument") or {}
        if not origem:
            sem_origem += 1
            continue

        e2e = str(origem.get("endToEndId") or "")
        # Chave de negócio preservada: reprocessar duas vezes não duplica, o
        # índice único barra a segunda tentativa. Idempotência por endToEndId.
        limpo = {
            "endToEndId": f"E{e2e.rsplit('-', 1)[-1]}" if e2e.startswith("INVALIDO-")
                          else (e2e or f"E{uuid.uuid4().hex[:31].upper()}"),
            "run_id": origem.get("run_id") or "reprocessamento-dlq",
            "sequencia": origem.get("sequencia"),
            "pagadorId": origem.get("pagadorId") or "P000000",
            "recebedorId": origem.get("recebedorId") or "R000000",
            "particao": origem.get("particao", 0),
            # Correções determinísticas do defeito que mandou o doc para a DLQ:
            "valor": Decimal128(f"{sintetico._sorteia_valor('PIX'):.2f}") if not isinstance(
                origem.get("valor"), Decimal128) else origem["valor"],
            "tipo": origem["tipo"] if origem.get("tipo") in sintetico._TIPOS else "PIX",
            "uf": origem["uf"] if origem.get("uf") in sintetico._UFS else "SP",
            "ts": comum._now(),
            "status": "reprocessada",
        }
        resultado = "reprocessado"
        try:
            conexao.sdb[config.COL_TX].insert_one(limpo)
            corrigidos += 1
        except DuplicateKeyError:
            ja_existiam += 1          # índice único confirma que já foi reprocessado
            resultado = "ja_existia"
        except PyMongoError:
            # Falha transitória não é confirmação de duplicidade: preservar o
            # item na DLQ evita perda de evento e permite nova tentativa.
            falharam += 1
            logger.exception("Falha transitória ao reprocessar item da DLQ")
            continue
        try:
            conexao.sdb[config.COL_DLQ_AUDIT].replace_one(
                {"_id": dlq_doc["_id"]},
                {
                    "_id": dlq_doc["_id"],
                    "run_id": limpo["run_id"],
                    "endToEndId": limpo["endToEndId"],
                    "resultado": resultado,
                    "resolvido_em": comum._now(),
                },
                upsert=True,
            )
        except PyMongoError:
            # Sem trilha de auditoria não removemos a evidência original.
            falharam += 1
            logger.exception("Falha ao registrar auditoria do reprocessamento da DLQ")
            continue
        remover.append(dlq_doc["_id"])

    if remover:
        conexao.sdb[config.COL_DLQ].delete_many({"_id": {"$in": remover}})

    return {
        "reprocessados": corrigidos,
        "ja_existiam": ja_existiam,
        "falharam": falharam,
        "sem_documento_de_origem": sem_origem,
        "removidos_da_dlq": len(remover),
    }


@router.post("/asp/dlq/reprocessar")
async def asp_dlq_reprocessar(limite: int = 1_000):
    limite = max(1, min(limite, 5_000))
    return await asyncio.to_thread(_reprocessa_dlq, limite)


@router.get("/asp/dlq")
async def asp_dlq(limit: int = 20):
    docs = await asyncio.to_thread(
        lambda: list(conexao.sdb[config.COL_DLQ].find({}, {"_id": 0}).limit(max(1, min(limit, 100))))
    )
    return {"total": len(docs), "documentos": json.loads(json.dumps(docs, default=str))}


@router.get("/asp/janelas")
async def asp_janelas(limit: int = 30):
    """Últimas janelas fechadas, direto da coleção que o processor alimenta."""
    corte = comum._now() - timedelta(hours=2)
    docs = await asyncio.to_thread(
        lambda: list(
            conexao.sdb[config.COL_WINDOWS]
            .find({"window_end": {"$gte": corte}}, {"_id": 0})
            .sort("window_end", -1)
            .limit(max(1, min(limit, 200)))
        )
    )
    return {
        "colecao": f"{config.STREAM_DB}.{config.COL_WINDOWS}",
        "desde": corte.isoformat(),
        "total": len(docs),
        "janelas": json.loads(json.dumps(docs, default=str)),
    }
