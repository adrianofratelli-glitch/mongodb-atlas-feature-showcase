"""Reconciliação fonte × destino (/reconciliacao)."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from bson import Decimal128
from fastapi import APIRouter, HTTPException, Query
from pymongo.errors import PyMongoError

from formato import brl

from . import conexao, config, digest, gerador, rastreio

logger = logging.getLogger("showcase.streaming")

router = APIRouter()

# Acima disto o digest de conteúdo deixa de ser calculado: ele exige ler cada
# documento da execução da fonte, e a varredura passaria a competir com a
# própria demonstração. Contagem e soma continuam valendo em qualquer volume —
# é o digest que é opcional, e a tela diz quando ele não foi calculado.
MAX_DOCS_DIGEST = 200_000

# Digest da fonte por (run_id, documentos, centavos, nao_numericos): a tela
# consulta a reconciliação a cada 3 s e reler 60 mil documentos a cada
# consulta não se justifica quando a fonte não mudou.
_digest_fonte_cache: dict[str, tuple[tuple[int, int, int], str]] = {}


def _digest_da_fonte(run_id: str) -> str:
    por_id: dict[str, bytes] = {}
    for doc in conexao.sdb[config.COL_TX].find({"run_id": run_id}):
        e2e = digest.chave_e2e(doc.get("endToEndId"))
        if e2e:
            por_id[e2e] = digest.digest_documento(doc)
    return digest.digest_agregado(por_id)


def _fonte_conferivel(run_id: str) -> dict[str, Any]:
    """Contagem, soma em centavos e digest de conteúdo, lidos da fonte no Atlas.

    Um `$group` só para contagem e soma. O digest exige ler cada documento e
    só é calculado depois que o gerador da execução parou: no meio do fluxo a
    fonte ainda está mudando e a comparação não teria significado.
    """
    linhas = list(conexao.sdb[config.COL_TX].aggregate([
        {"$match": {"run_id": run_id}},
        {"$group": {
            "_id": None,
            "documentos": {"$sum": 1},
            # `valor` é Decimal128 no caminho normal e string no evento inválido
            # injetado de propósito. O `$isNumber` mantém o inválido fora da soma
            # e contado à parte, que é exatamente como a DLQ o trata.
            "centavos": {"$sum": {"$cond": [
                {"$isNumber": "$valor"},
                {"$round": [{"$multiply": [{"$toDecimal": "$valor"}, 100]}, 0]},
                0,
            ]}},
            "nao_numericos": {"$sum": {"$cond": [{"$isNumber": "$valor"}, 0, 1]}},
        }},
    ]))
    linha = linhas[0] if linhas else {}
    documentos = int(linha.get("documentos") or 0)
    bruto = linha.get("centavos") or 0
    centavos = int(bruto.to_decimal() if isinstance(bruto, Decimal128) else bruto)
    nao_numericos = int(linha.get("nao_numericos") or 0)

    digest: str | None = None
    if documentos == 0:
        digest_estado = "sem_documentos"
    elif documentos > MAX_DOCS_DIGEST:
        digest_estado = "acima_do_limite"
    elif gerador.generator.running and gerador.generator.run_id == run_id:
        digest_estado = "aguardando_fim_da_execucao"
    else:
        assinatura = (documentos, centavos, nao_numericos)
        em_cache = _digest_fonte_cache.get(run_id)
        if em_cache and em_cache[0] == assinatura:
            digest = em_cache[1]
            digest_estado = "calculado"
        else:
            try:
                digest = _digest_da_fonte(run_id)
            except PyMongoError:
                # Eleição de primary ou rede: ler documento a documento estoura o
                # socket. A conferência segue com contagem e valor; o digest volta
                # na próxima consulta (a tela consulta a cada 3 s). Nada em cache.
                logger.warning("Digest da fonte indisponível agora para %s", run_id, exc_info=True)
                digest_estado = "indisponivel"
            else:
                _digest_fonte_cache.clear()
                _digest_fonte_cache[run_id] = (assinatura, digest)
                digest_estado = "calculado"

    return {
        "documentos": documentos,
        "centavos": centavos,
        "nao_numericos": nao_numericos,
        "digest": digest,
        "digest_estado": digest_estado,
    }


def _reconcile_run(run_id: str) -> dict[str, Any]:
    fonte = _fonte_conferivel(run_id)
    source = fonte["documentos"]
    asp_rows = list(conexao.sdb[config.COL_WINDOWS].aggregate([
        {"$match": {"run_id": run_id}},
        {"$group": {
            "_id": None,
            "processadas": {"$sum": "$qtd"},
            "alertas_valor_alto": {"$sum": "$alertas_valor_alto"},
            "volume": {"$sum": "$volume"},
            "janelas": {"$sum": 1},
        }},
    ]))
    asp_processed = int(asp_rows[0].get("processadas") or 0) if asp_rows else 0
    alertas = int(asp_rows[0].get("alertas_valor_alto") or 0) if asp_rows else 0
    asp_janelas = int(asp_rows[0].get("janelas") or 0) if asp_rows else 0
    asp_centavos = digest.centavos_de(asp_rows[0].get("volume")) if asp_rows else 0
    dlq_aberta = conexao.sdb[config.COL_DLQ].count_documents({
        "$or": [
            {"doc.fullDocument.run_id": run_id},
            {"fullDocument.run_id": run_id},
        ]
    })
    dlq_resolvida = conexao.sdb[config.COL_DLQ_AUDIT].count_documents({"run_id": run_id})
    dlq = dlq_aberta + dlq_resolvida
    observed = rastreio.run_tracker.snapshot(run_id)

    def channel(name: str) -> dict[str, Any]:
        data = observed.get(name, {
            "unicos": 0, "duplicados": 0, "completo_em_memoria": True,
            "centavos": 0, "nao_numericos": 0, "digest": None,
        })
        contagem_ok = source > 0 and data["unicos"] == source
        # Valor e digest só têm significado quando a contagem já fechou: no meio
        # do fluxo eles divergem porque falta evento, não porque algo mudou.
        valor_ok = contagem_ok and data.get("centavos", 0) == fonte["centavos"]
        digest_ok = (
            contagem_ok
            and fonte["digest"] is not None
            and data.get("digest") == fonte["digest"]
        )
        # Sem digest calculável (acima do limite), a conferência fica na
        # contagem e na soma — e a resposta diz isso em `digest_estado`.
        digest_dispensado = fonte["digest_estado"] == "acima_do_limite"
        return {
            **data,
            "pendentes": max(source - data["unicos"], 0),
            "reconciliado": contagem_ok and valor_ok and (digest_ok or digest_dispensado),
            "contagem_confere": contagem_ok,
            "valor_confere": valor_ok,
            "digest_confere": digest_ok if fonte["digest"] is not None else None,
            "valor": round(data.get("centavos", 0) / 100, 2),
        }

    asp_accounted = asp_processed + dlq
    # O ASP soma doubles e arredonda o volume em cada janela fechada: o erro é de
    # até meio centavo por janela, e comparar ao centavo exato acusaria
    # divergência onde só existe arredondamento. A tolerância é declarada, não
    # escondida — e cresce só com o número de janelas, nunca com o volume.
    dlq_centavos = 0
    for dlq_doc in conexao.sdb[config.COL_DLQ].find(
        {"$or": [{"doc.fullDocument.run_id": run_id}, {"fullDocument.run_id": run_id}]},
        {"_id": 0, "doc.fullDocument.valor": 1, "fullDocument.valor": 1},
    ):
        origem = dlq_doc.get("doc", {}).get("fullDocument") or dlq_doc.get("fullDocument") or {}
        dlq_centavos += digest.centavos_de(origem.get("valor")) or 0
    tolerancia_centavos = max(1, asp_janelas)
    asp_valor_ok = (
        asp_accounted == source
        and source > 0
        and abs((asp_centavos + dlq_centavos) - fonte["centavos"]) <= tolerancia_centavos
    )
    return {
        "run_id": run_id,
        "gerador_ativo": gerador.generator.running and gerador.generator.run_id == run_id,
        "fonte": {
            "inseridas": source,
            "colecao": f"{config.STREAM_DB}.{config.COL_TX}",
            "valor": round(fonte["centavos"] / 100, 2),
            "centavos": fonte["centavos"],
            "nao_numericos": fonte["nao_numericos"],
            "digest": fonte["digest"],
            "digest_estado": fonte["digest_estado"],
        },
        "change_streams": channel("change_streams"),
        "kafka": channel("kafka"),
        "asp": {
            "agregadas": asp_processed,
            "dlq_aberta": dlq_aberta,
            "dlq_resolvida": dlq_resolvida,
            "dlq_total": dlq,
            "contabilizadas": asp_accounted,
            "pendentes": max(source - asp_accounted, 0),
            "reconciliado": source > 0 and asp_accounted == source and asp_valor_ok,
            "contagem_confere": source > 0 and asp_accounted == source,
            "valor_confere": asp_valor_ok,
            "digest_confere": None,   # o ASP entrega agregado; não há documento para comparar
            "alertas_valor_alto": alertas,
            "valor": round((asp_centavos + dlq_centavos) / 100, 2),
            "janelas": asp_janelas,
            "tolerancia_valor": round(tolerancia_centavos / 100, 2),
        },
        "conferencia": {
            "valor_fonte": round(fonte["centavos"] / 100, 2),
            "digest_fonte": fonte["digest"],
            "digest_calculado": fonte["digest"] is not None,
            "digest_estado": fonte["digest_estado"],
            "limite_digest": MAX_DOCS_DIGEST,
            "verificado": [
                "contagem de documentos únicos por endToEndId",
                "soma dos valores em centavos inteiros",
                "digest de conteúdo: SHA-256 da forma canônica de cada documento (todos os campos), "
                "agregado em ordem de endToEndId",
            ],
            "nota": (
                "Contagem prova que nada faltou. A soma em centavos é leitura de volume e, sozinha, não "
                "prova que nada foi transformado: mutações que se compensam mantêm a soma. O digest de "
                "conteúdo compara cada documento campo a campo (forma canônica: valor numérico, não tipo "
                "BSON) e só bate quando Change Streams e Kafka viram os mesmos documentos com o mesmo "
                "conteúdo da fonte. O ASP entrega agregado por janela: ele confere por contagem e valor "
                f"dentro de ±{brl(tolerancia_centavos / 100)} ({asp_janelas} janela(s) arredondadas "
                "a 2 casas), sem digest de documento."
            ),
        },
        "final": (
            "reconciliado"
            if source > 0
            and not gerador.generator.running
            and channel("change_streams")["reconciliado"]
            and channel("kafka")["reconciliado"]
            and asp_accounted == source
            and asp_valor_ok
            else "em_processamento"
        ),
        "escopo": (
            "Contadores de Change Streams e Kafka valem desde o início deste processo da API; "
            "fonte, ASP e DLQ são consultados no Atlas."
        ),
    }


@router.get("/reconciliacao")
async def reconciliacao(
    run_id: str | None = Query(default=None, min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_.:-]+$"),
):
    alvo = run_id or gerador.generator.run_id
    if not alvo:
        ultimo = await asyncio.to_thread(
            lambda: conexao.sdb[config.COL_TX].find_one(
                {"run_id": {"$type": "string"}},
                {"run_id": 1},
                sort=[("ts", -1)],
            )
        )
        alvo = ultimo.get("run_id") if ultimo else None
    if not alvo:
        return {"estado": "sem_execucao", "mensagem": "Inicie o gerador para criar uma execução reconciliável."}
    try:
        return await asyncio.to_thread(_reconcile_run, alvo)
    except PyMongoError as exc:
        # Atlas instável (eleição, rede): 503 explícito, não "Falha interna". A tela
        # mantém a última conferência e tenta de novo no próximo ciclo.
        logger.warning("Reconciliação indisponível agora: %s", type(exc).__name__)
        raise HTTPException(status_code=503, detail="Atlas indisponível no momento; a conferência tenta de novo.") from exc
