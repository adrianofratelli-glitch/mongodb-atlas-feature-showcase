"""Conexões: banco síncrono, cliente async preguiçoso e índices."""

from __future__ import annotations

from pymongo import AsyncMongoClient

from database import client

from . import config, gerador

sdb = client[config.STREAM_DB]

# Cliente assíncrono, usado SÓ pela escrita do modo individual. Tudo o mais
# (change streams, reconciliação, preflight) segue no cliente síncrono: a
# mudança é cirúrgica de propósito, para não reescrever o módulo inteiro atrás
# de uma otimização do gerador.
#
# Criado sob demanda porque um AsyncMongoClient precisa nascer dentro de um
# event loop em execução; instanciá-lo no import prenderia o cliente ao loop
# errado e o primeiro insert falharia.
_acliente: "AsyncMongoClient | None" = None


def acol_tx():
    """Coleção de transações no driver assíncrono."""
    global _acliente
    if _acliente is None:
        _acliente = AsyncMongoClient(
            config.settings.mongo_uri,
            appname="atlas-showcase-async",
            maxPoolSize=gerador.Generator.WORKERS_MAX + 20,
            serverSelectionTimeoutMS=config.settings.mongo_timeout_ms,
            timeoutMS=config.ESCRITA_TIMEOUT_MS,
        )
    return _acliente[config.STREAM_DB][config.COL_TX]


async def fechar_cliente_async() -> None:
    """Encerra o cliente assíncrono no shutdown da aplicação."""
    global _acliente
    if _acliente is not None:
        await _acliente.close()
        _acliente = None


# ---------------------------------------------------------------------------
# Gerador de escritas — alimenta as três colunas
# ---------------------------------------------------------------------------
TTL_INDEX_NAME = "ts_ttl"


def _ensure_indexes() -> None:
    """
    Garante o índice único de endToEndId, o índice de reconciliação em `run_id`
    e o TTL em `ts` com a janela atual.

    `run_id` existe por causa de /streaming/reconciliacao: a tela conta a fonte
    a cada poucos segundos, e sem índice esse count_documents é um COLLSCAN da
    coleção inteira. Repetido em laço durante a demo, ele puxava todos os
    documentos vivos pelo cache do WiredTiger — era o maior consumidor de CPU e
    de memória do cluster, e o que fazia o auto-scaling sair do M20.

    O TTL é ajustado por collMod no índice que JÁ existe (procurado pela chave,
    não pelo nome): create_index recusa um segundo índice sobre {ts: 1} com
    expireAfterSeconds diferente, e versões anteriores desta PoV criaram esse
    índice com outro nome.
    """
    sdb[config.COL_TX].create_index("endToEndId", unique=True, name="endToEndId_unique")
    sdb[config.COL_TX].create_index("run_id", name="run_id_reconciliacao")

    existente = None
    for indice in sdb[config.COL_TX].list_indexes():
        if dict(indice.get("key", {})) == {"ts": 1}:
            existente = indice
            break

    if existente is None:
        sdb[config.COL_TX].create_index("ts", expireAfterSeconds=config.TTL_SECONDS, name=TTL_INDEX_NAME)
        return

    if existente["name"] != TTL_INDEX_NAME:
        # Nome legado (ts_ttl_2h de versões anteriores): recria com o nome atual
        # para não deixar um índice chamado "2h" valendo outra coisa no Compass.
        sdb[config.COL_TX].drop_index(existente["name"])
        sdb[config.COL_TX].create_index("ts", expireAfterSeconds=config.TTL_SECONDS, name=TTL_INDEX_NAME)
    elif existente.get("expireAfterSeconds") != config.TTL_SECONDS:
        sdb.command({
            "collMod": config.COL_TX,
            "index": {"name": TTL_INDEX_NAME, "expireAfterSeconds": config.TTL_SECONDS},
        })
