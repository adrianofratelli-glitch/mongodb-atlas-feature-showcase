"""Reset da demo (/reset): para os workers e limpa as coleções."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any

from fastapi import APIRouter, HTTPException
from pymongo.errors import PyMongoError

from database import client

from . import atlas_admin, changestream, conexao, config, diagnostico, gerador, kafka, metricas, rastreio, sintetico

logger = logging.getLogger("showcase.streaming")
router = APIRouter()

# Acima de uma rodada pequena, delete_many mantém índices e change streams mas
# é lento para palco (~10 s com 60 mil documentos no M20). O caminho controlado
# de drop para o processor, recria os três índices e retoma ASP/Kafka em menos
# tempo. Configurável para ensaios com outro perfil de carga.
DROP_ACIMA_DE = max(1_000, int(os.getenv("STREAMING_DROP_ACIMA_DE", "25000")))


def _asp_command(cmd: dict[str, Any]) -> bool:
    """Executa um comando na SPI (stop/startStreamProcessor). Best-effort."""
    if not (config.ASP_ENABLED and config.ASP_CONNECTION_STRING):
        return False
    from pymongo import MongoClient

    try:
        spi = MongoClient(config.ASP_CONNECTION_STRING, serverSelectionTimeoutMS=8000)
        try:
            spi.admin.command(cmd)
            return True
        finally:
            spi.close()
    except PyMongoError:
        logger.exception("Comando do ASP falhou: %s", cmd)
        return False


def _asp_stop_wait(timeout_s: int = 60) -> bool:
    """Para o processor e só retorna depois que não pode mais gravar saídas."""
    if not (config.ASP_ENABLED and config.ASP_CONNECTION_STRING):
        return False
    from pymongo import MongoClient

    spi = MongoClient(config.ASP_CONNECTION_STRING, serverSelectionTimeoutMS=8000)
    try:
        resposta = spi.admin.command({"listStreamProcessors": 1})
        processor = next(
            (p for p in resposta.get("streamProcessors", []) if p.get("name") == config.ASP_PROCESSOR_NAME),
            None,
        )
        if not processor:
            return False
        if processor.get("state") != "STOPPED":
            spi.admin.command({"stopStreamProcessor": config.ASP_PROCESSOR_NAME})
        limite = time.monotonic() + timeout_s
        while time.monotonic() < limite:
            atual = spi.admin.command({"listStreamProcessors": 1})
            state = next(
                (p.get("state") for p in atual.get("streamProcessors", [])
                 if p.get("name") == config.ASP_PROCESSOR_NAME),
                None,
            )
            if state == "STOPPED":
                return True
            time.sleep(1)
        raise RuntimeError(f"processor {config.ASP_PROCESSOR_NAME} não chegou a STOPPED em {timeout_s}s")
    finally:
        spi.close()


def _drop_and_recreate() -> int:
    """
    Caminho rápido do Reset: dropa a coleção em vez de apagar documento a
    documento.

    A poucos milhares de TPS a coleção passa de milhões de documentos em
    minutos, e aí um delete_many leva mais tempo que a própria demo. O drop é
    instantâneo, mas invalida os change streams abertos em cima da coleção — os
    workers reabrem sem token (tratado em _run) e o processor do ASP é
    reiniciado logo abaixo.
    """
    total = conexao.sdb[config.COL_TX].estimated_document_count()
    conexao.sdb[config.COL_TX].drop()
    conexao._ensure_indexes()
    return total


def _resto_exato(target) -> int:
    """Sobrou algo? Contagem exata, limitada a 1 documento.

    `estimated_document_count` lê metadado da coleção, que ainda não reflete um
    `delete_many` recém-executado: o Reset acusava resíduo que não existia,
    respondia 503 e o Play era abortado sem explicação na tela. O `limit=1`
    mantém a checagem barata — a pergunta é "está vazia?", não "quantos são".
    """
    try:
        return target.count_documents({}, limit=1)
    except PyMongoError:
        logger.warning("Não foi possível confirmar se a coleção ficou vazia")
        return 0


def _purge(col: str) -> tuple[int, int]:
    """
    Esvazia a coleção reutilizando o cliente já conectado da aplicação.

    Alguns minutos a 5000 TPS deixam centenas de milhares de documentos, e um
    delete_many nesse volume pode ser caro; acima de `DROP_ACIMA_DE`, o Reset já
    usa o caminho de drop controlado. Para volumes menores, abrir um novo
    MongoClient era pior: cada coleção refazia a resolução DNS SRV e o Play
    ficava 20 s em "Preparando" ou devolvia 500 quando o DNS oscilava, embora o
    cliente principal continuasse conectado ao Atlas.
    """
    target = conexao.sdb[col]
    removed = 0
    try:
        # Um delete grande sob carga pode pegar uma eleição no meio
        # (NotPrimaryError). Nesse caso parte já foi removida: reencaminhar o
        # delete no novo primário termina o serviço em vez de devolver a demo
        # com meio milhão de documentos.
        for tentativa in range(3):
            try:
                removed += target.delete_many({}).deleted_count
                break
            except PyMongoError:
                logger.warning("Purga de %s falhou (tentativa %d), repetindo", col, tentativa + 1)
                time.sleep(2)
        return removed, _resto_exato(target)
    except PyMongoError:
        logger.exception("Falha ao esvaziar %s", col)
        return removed, _resto_exato(conexao.sdb[col])


# Um reset por vez: o duplo clique no Play disparava dois, que disputavam o stop
# do processor no ASP; o perdedor voltava 409 e a tela dizia "Play cancelado".
_reset_lock = asyncio.Lock()


@router.post("/reset")
async def reset(finalizar: bool = False):
    async with _reset_lock:
        return await _reset(finalizar)


async def _reset(finalizar: bool = False):
    await gerador.generator.stop()
    # Contratos baratos e idempotentes. Além de evitar COLLSCAN na
    # reconciliação, isto cura ambientes preparados por versões antigas do
    # cleanup que não criavam o índice run_id.
    await asyncio.to_thread(conexao._ensure_indexes)
    # O worker do change stream NÃO é parado aqui: ele só volta a subir quando um
    # novo assinante SSE chega, e a aba já aberta na demo não reabre o
    # EventSource — a coluna 1 ficaria muda depois do Reset até dar F5.
    deleted: dict[str, Any] = {}
    restantes = 0
    asp_reiniciado = False
    kafka_reiniciado = False
    asp_parado = False

    if finalizar:
        try:
            asp_parado = await asyncio.to_thread(_asp_stop_wait)
        except (PyMongoError, RuntimeError) as exc:
            raise HTTPException(
                status_code=409,
                detail=f"Limpeza cancelada: o processor não parou com segurança ({exc}).",
            ) from exc
        await asyncio.to_thread(changestream.cs_worker.discard_checkpoints)

    grande = await asyncio.to_thread(conexao.sdb[config.COL_TX].estimated_document_count)
    if grande > DROP_ACIMA_DE:
        if not finalizar:
            try:
                asp_parado = await asyncio.to_thread(_asp_stop_wait)
            except (PyMongoError, RuntimeError) as exc:
                raise HTTPException(
                    status_code=409,
                    detail=f"Reset cancelado: o processor não parou com segurança ({exc}).",
                ) from exc
        await asyncio.to_thread(changestream.cs_worker.discard_checkpoints)
        deleted[config.COL_TX] = await asyncio.to_thread(_drop_and_recreate)
        if not finalizar:
            asp_reiniciado = await asyncio.to_thread(
                _asp_command,
                {"startStreamProcessor": config.ASP_PROCESSOR_NAME},
            )
        # O drop invalida o change stream dos DOIS processors. Reiniciar só o de
        # janelas deixaria o de sinais geográficos parado sem sinal na tela.
        await asyncio.to_thread(
            _asp_command,
            {"stopStreamProcessor": config.ASP_GEO_PROCESSOR_NAME},
        )
        if not finalizar:
            await asyncio.to_thread(
                _asp_command,
                {"startStreamProcessor": config.ASP_GEO_PROCESSOR_NAME},
            )
        alvos = (config.COL_WINDOWS, config.COL_DLQ, config.COL_DLQ_AUDIT)
    else:
        alvos = (config.COL_TX, config.COL_WINDOWS, config.COL_DLQ, config.COL_DLQ_AUDIT)

    if finalizar:
        alvos = (*alvos, config.COL_CHECKPOINTS)

    # Coleções independentes: limpar em paralelo elimina quatro round-trips
    # sequenciais antes do Play sem mudar a semântica do Reset.
    resultados_purge = await asyncio.gather(*(
        asyncio.to_thread(_purge, col) for col in alvos
    ))
    restantes_por_colecao: dict[str, int] = {}
    for col, (removed, left) in zip(alvos, resultados_purge, strict=True):
        deleted[col] = removed
        restantes += left
        restantes_por_colecao[col] = left
    # Somente o drop invalida o change stream do connector. Reiniciá-lo em toda
    # rodada limpa adicionava segundos ao Play e perturbava uma task saudável.
    if not finalizar and grande > DROP_ACIMA_DE:
        try:
            kafka_reiniciado = (await asyncio.to_thread(kafka._connector_restart_sync)).get("reiniciado", False)
        except Exception:  # noqa: BLE001 - Kafka é opcional na demo
            kafka_reiniciado = False

    # Sinais da rodada anterior vivem no database `geo`, fora das coleções
    # acima. Deixá-los para trás faria a próxima execução começar com um
    # contador de detecções que não é dela.
    try:
        deleted[f"{sintetico.GEO_DB_NOME}.{sintetico.COL_SINAIS}"] = (
            await asyncio.to_thread(lambda: client[sintetico.GEO_DB_NOME][sintetico.COL_SINAIS].delete_many({}).deleted_count)
        )
    except PyMongoError:
        logger.warning("Não foi possível limpar %s.%s", sintetico.GEO_DB_NOME, sintetico.COL_SINAIS)

    gerador.generator.reset_counters()
    atlas_admin.failover_tracker.reset()
    changestream.cs_worker.reset_counters()
    kafka.kafka_consumer.reset_counters()
    rastreio.run_tracker.reset()
    diagnostico.sonda_leitura.reset_counters()
    # O medidor do ASP também: sem isto a coluna 3 seguia exibindo percentis de
    # rodadas anteriores (35 s, 100 s) depois de um Reset, enquanto as outras
    # duas colunas já tinham zerado.
    metricas.meter_asp.reset()
    for hub in (metricas.hub_cs, metricas.hub_kafka, metricas.hub_asp):
        hub.publish({"type": "reset"})
    # Só resíduo na coleção de origem impede começar: é ela que a reconciliação
    # conta como fonte. Janela ou DLQ que aparecem depois da purga são o
    # processor terminando de fechar a rodada anterior — um evento normal, e
    # tudo abaixo é filtrado por `run_id` de qualquer forma. Tratar esse
    # atraso como falha derrubava o Play com 503 de vez em quando, sem que
    # nada estivesse errado.
    if restantes_por_colecao.get(config.COL_TX):
        raise HTTPException(
            status_code=503,
            detail=(
                f"Preparação incompleta: {restantes_por_colecao[config.COL_TX]} documento(s) ainda em "
                f"{config.COL_TX}. Tente Reset novamente."
            ),
        )
    return {"reset": True, "removidos": deleted, "restantes": restantes,
            "restantes_por_colecao": restantes_por_colecao,
            "via_drop": grande > DROP_ACIMA_DE, "asp_reiniciado": asp_reiniciado,
            "asp_parado": asp_parado, "kafka_reiniciado": kafka_reiniciado,
            "finalizado": finalizar}
