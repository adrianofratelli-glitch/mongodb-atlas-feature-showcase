"""Injeção de falhas (/falha/*) e contrato do evento."""

from __future__ import annotations

import asyncio
import uuid

from fastapi import APIRouter, HTTPException

from . import atlas_admin, changestream, comum, conexao, config, gerador, kafka

router = APIRouter()

@router.post("/falha/failover")
async def falha_failover():
    """Força uma eleição de primary no cluster de demonstração.

    É a falha que um time de plataforma pede: não derrubar um conector, e sim
    tirar o primary do banco embaixo de uma carga confirmada.
    """
    if not config.settings.atlas_configured:
        raise HTTPException(
            status_code=503,
            detail="Credenciais da Atlas Admin API não configuradas; o teste de failover precisa delas.",
        )
    if not gerador.generator.running:
        raise HTTPException(
            status_code=409,
            detail="Inicie o fluxo antes: uma eleição sem carga em andamento não demonstra retomada.",
        )
    if atlas_admin.failover_tracker.estado == "em_curso":
        raise HTTPException(status_code=409, detail="Já existe uma eleição em curso.")

    atlas_admin.failover_tracker.reset()
    atlas_admin.failover_tracker.estado = "em_curso"
    atlas_admin.failover_tracker.iniciado_em = comum._now()
    atlas_admin.failover_tracker.run_id = gerador.generator.run_id
    atlas_admin.failover_tracker.erros_no_inicio = gerador.generator.write_errors
    atlas_admin.failover_tracker.inseridos_no_inicio = gerador.generator.inserted
    atlas_admin.failover_tracker.eventos_cs_no_inicio = changestream.cs_worker.events

    try:
        via = await asyncio.to_thread(atlas_admin._atlas_test_failover_sync)
    except Exception as exc:  # noqa: BLE001 - a mensagem precisa chegar à tela
        atlas_admin.failover_tracker.estado = "falhou"
        atlas_admin.failover_tracker.detalhe = str(exc)
        raise HTTPException(
            status_code=503,
            detail=f"O Atlas recusou o teste de failover: {exc}",
        ) from exc

    novo_fim = gerador.generator.estender(atlas_admin.FAILOVER_EXTENSAO_S)
    atlas_admin.failover_tracker.detalhe = (
        "Eleição solicitada ao Atlas. A carga continua correndo e foi estendida para o evento "
        "caber inteiro na execução."
    )
    asyncio.create_task(atlas_admin._acompanha_failover())
    return {
        "disparado": True,
        "via": via,
        "extensao_s": atlas_admin.FAILOVER_EXTENSAO_S,
        "ends_at": novo_fim.isoformat() if novo_fim else None,
        "detalhe": atlas_admin.failover_tracker.detalhe,
    }


@router.get("/falha/failover/status")
async def falha_failover_status():
    return atlas_admin.failover_tracker.snapshot()


@router.post("/falha/connector")
async def falha_connector(body: kafka.FalhaConnector):
    """Derruba a coluna 2 no meio do fluxo e a traz de volta."""
    try:
        return await asyncio.to_thread(kafka._connector_derrubar_sync, body.segundos)
    except Exception as exc:  # noqa: BLE001 - Kafka é opcional
        raise HTTPException(status_code=503, detail=f"Connect indisponível: {type(exc).__name__}") from exc


@router.post("/falha/evento-invalido")
async def falha_evento_invalido():
    """
    Grava um documento que viola o `$validate` do processor.

    Ele é uma transação legítima do ponto de vista da coleção — passa no índice
    único e entra na contagem da fonte —, mas tem `valor` como string. O ASP o
    desvia para a DLQ e continua rodando: é a diferença entre um evento ruim e
    um pipeline parado.
    """
    doc = {
        "endToEndId": f"X{uuid.uuid4().hex[:31].upper()}",
        "run_id": gerador.generator.run_id or "execucao-local",
        "canal": "PIX",
        "particao": 0,
        "valor": "isto-nao-e-um-numero",
        "tipo": "PIX",
        "uf": "SP",
        "ts": comum._now(),
        "status": "liquidada",
        "injetado": "falha-demo",
    }
    await conexao.acol_tx().insert_one(doc)
    return {
        "injetado": True,
        "endToEndId": doc["endToEndId"],
        "detalhe": f"documento com `valor` string gravado; o ASP deve desviá-lo para {config.STREAM_DB}.{config.COL_DLQ}",
    }


# Contrato do evento publicado, espelhando o `$validate` do processor em
# `scripts/setup-asp.js`. Fica aqui para a tela poder mostrar o contrato que
# está valendo em vez de descrevê-lo em prosa — e para a injeção de mudança
# incompatível ser lida contra o mesmo texto que o cliente acabou de ver.
CONTRATO_EVENTO = [
    {"campo": "endToEndId", "tipo": "string", "obrigatorio": True,
     "nota": "chave de negócio; índice único e base da idempotência"},
    {"campo": "run_id", "tipo": "string", "obrigatorio": True,
     "nota": "identifica a execução na reconciliação"},
    {"campo": "valor", "tipo": "decimal | double | int | long", "obrigatorio": True,
     "nota": "monetário; a reconciliação soma em centavos inteiros"},
    {"campo": "tipo", "tipo": "enum: PIX, CARTAO_DEBITO, CARTAO_CREDITO", "obrigatorio": True,
     "nota": "canal do evento; valor fora do enum vai para a DLQ"},
    {"campo": "uf", "tipo": "string", "obrigatorio": True,
     "nota": "chave de agregação das janelas"},
]


@router.get("/contrato")
async def contrato():
    """O contrato que o processor exige, e o que acontece quando ele é violado."""
    return {
        "fonte": "$validate ($jsonSchema) do processor, com validationAction: dlq",
        "processor": config.ASP_PROCESSOR_NAME,
        "campos": CONTRATO_EVENTO,
        "chave_kafka": "document key do MongoDB (_id)",
        "formato": "JSON, sem Schema Registry nesta PoV",
        "politica": (
            "Documento fora do contrato não para o pipeline e não é descartado em silêncio: "
            "vai para a DLQ com o motivo, e a reconciliação o contabiliza."
        ),
        "fora_de_escopo": (
            "Registro versionado, compatibilidade entre versões e ownership entre squads são "
            "decisões de produção. O que esta PoV demonstra é o comportamento diante da violação."
        ),
    }


@router.post("/falha/schema-incompativel")
async def falha_schema_incompativel():
    """Publica uma "nova versão" do evento que quebra o contrato.

    O caso real: alguém renomeia `valor` para `amount` numa squad e publica.
    O campo obrigatório some, o processor rejeita pelo `$jsonSchema` e o
    documento vai para a DLQ com o motivo — o pipeline não para e nenhum
    consumidor recebe um evento que não sabe ler.
    """
    doc = {
        "endToEndId": f"S{uuid.uuid4().hex[:31].upper()}",
        "run_id": gerador.generator.run_id or "execucao-local",
        "canal": "PIX",
        "particao": 0,
        # `valor` renomeado: é exatamente a mudança incompatível que um
        # Schema Registry recusaria no registro.
        "amount": 123.45,
        "tipo": "PIX",
        "uf": "SP",
        "ts": comum._now(),
        "status": "liquidada",
        "injetado": "falha-demo-schema",
        "schema_versao": "2",
    }
    await conexao.acol_tx().insert_one(doc)
    return {
        "injetado": True,
        "endToEndId": doc["endToEndId"],
        "mudanca": "campo obrigatório `valor` renomeado para `amount`",
        "detalhe": (
            f"evento fora do contrato gravado; o processor deve recusá-lo pelo $jsonSchema e "
            f"registrá-lo em {config.STREAM_DB}.{config.COL_DLQ} sem parar"
        ),
    }
