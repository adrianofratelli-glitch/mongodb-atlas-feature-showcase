"""Kafka Connect: consumidor, connectors e rotas /kafka*."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from . import comum, config, digest, metricas, rastreio

logger = logging.getLogger("showcase.streaming")

router = APIRouter()

# ---------------------------------------------------------------------------
# COLUNA 2 — MongoDB Kafka Connector
# ---------------------------------------------------------------------------
def _parse_ts(value: Any) -> datetime | None:
    """O connector serializa datas como {"$date": ...} ou ISO-8601, conforme a config."""
    if isinstance(value, dict):
        value = value.get("$date", value.get("$numberLong"))
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


class KafkaConsumer:
    """
    Consumidor do tópico publicado pelo source connector. aiokafka é importado
    tarde e de forma opcional: sem a dependência (ou sem broker no ar) a coluna
    apenas reporta "nao_configurado" — o resto do módulo continua funcionando.
    """

    def __init__(self) -> None:
        self.task: asyncio.Task | None = None
        self.messages = 0
        self.last_offset: int | None = None
        self.estado = "nao_configurado"
        self.detalhe = "consumidor ainda não iniciado"
        self._ultimo_feed = 0.0
        self._ultima_metrica = 0.0

    @property
    def running(self) -> bool:
        return self.task is not None and not self.task.done()

    def reset_counters(self) -> None:
        self.messages = 0
        self.last_offset = None
        metricas.meter_kafka.reset()

    async def restart(self) -> None:
        task, self.task = self.task, None
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self.estado = "reiniciando"
        self.detalhe = "reabrindo o mesmo consumer group a partir do offset confirmado"
        self.ensure_started()

    def ensure_started(self) -> None:
        if not self.running:
            self.task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        try:
            from aiokafka import AIOKafkaConsumer          # import tardio/opcional
        except ImportError:
            self.estado = "nao_configurado"
            self.detalhe = "aiokafka não instalado (pip install -r backend/requirements.txt)"
            metricas.hub_kafka.publish({"type": "status", "estado": self.estado, "detalhe": self.detalhe})
            return

        consumer = AIOKafkaConsumer(
            config.TOPIC,
            bootstrap_servers=config.KAFKA_BROKERS,
            group_id=config.KAFKA_CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            auto_commit_interval_ms=1_000,
        )
        try:
            await consumer.start()
        except asyncio.CancelledError:
            # Reinício chegou no meio do start (duplo clique em "Reiniciar"): sem
            # o stop, a conexão vazava ("Unclosed AIOKafkaConsumer").
            await consumer.stop()
            raise
        except Exception as exc:  # noqa: BLE001 - broker fora do ar é estado esperado da demo
            await consumer.stop()
            self.estado = "nao_configurado"
            self.detalhe = f"broker {config.KAFKA_BROKERS} inacessível: {type(exc).__name__}"
            metricas.hub_kafka.publish({"type": "status", "estado": self.estado, "detalhe": self.detalhe})
            return

        self.estado = "consumindo"
        self.detalhe = f"tópico {config.TOPIC} em {config.KAFKA_BROKERS}"
        metricas.hub_kafka.publish({"type": "status", "estado": self.estado, "detalhe": self.detalhe})
        try:
            async for msg in consumer:
                try:
                    doc = json.loads(msg.value)
                except (ValueError, TypeError):
                    continue
                try:
                    ts = _parse_ts(doc.get("ts"))
                    latency_ms = round((comum._now() - ts).total_seconds() * 1000, 1) if ts else None
                    self.messages += 1
                    self.last_offset = msg.offset
                    # O connector publica JSON: `valor` chega como número ou como
                    # `{"$numberDecimal": "..."}`, dependendo do modo de saída.
                    rastreio.run_tracker.record(
                        "kafka", doc.get("run_id"), doc.get("endToEndId"), digest._valor_json(doc.get("valor")),
                        doc=doc,
                    )
                    metricas.meter_kafka.record(latency_ms)      # percentis sobre 100% das mensagens

                    agora = time.monotonic()
                    if agora - self._ultimo_feed >= config.FEED_INTERVALO_S:
                        self._ultimo_feed = agora
                        metricas.hub_kafka.publish({
                            "type": "mensagem",
                            "endToEndId": doc.get("endToEndId"),
                            "run_id": doc.get("run_id"),
                            "uf": doc.get("uf"),
                            "tipo": doc.get("tipo"),
                            "partition": msg.partition,
                            "offset": msg.offset,
                            "latency_ms": latency_ms,
                        })
                    if agora - self._ultima_metrica >= config.METRICAS_INTERVALO_S:
                        self._ultima_metrica = agora
                        metricas.hub_kafka.publish({
                            "type": "metricas",
                            "mensagens": self.messages,
                            "offset_atual": self.last_offset,
                            **metricas.meter_kafka.snapshot(),
                        })
                except Exception:  # noqa: BLE001
                    # Uma mensagem que não se processa (ex.: id inesperado) é registrada
                    # e pulada; antes ela matava o consumidor e a coluna Kafka ficava
                    # parada pelo resto da demo.
                    logger.exception("Mensagem Kafka ignorada no offset %s", getattr(msg, "offset", None))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self.estado = "erro"
            self.detalhe = f"{type(exc).__name__}: {exc}"
            metricas.hub_kafka.publish({"type": "status", "estado": self.estado, "detalhe": self.detalhe})
        finally:
            await consumer.stop()


kafka_consumer = KafkaConsumer()


def _connectores_do_showcase(sessao) -> list[str]:
    """Nomes dos connectors desta PoV: o único, ou os particionados -0, -1, ..."""
    resp = sessao.get(f"{config.CONNECT_URL.rstrip('/')}/connectors", timeout=3)
    resp.raise_for_status()
    return sorted(
        n for n in resp.json()
        if n == config.CONNECTOR_NAME or n.startswith(f"{config.CONNECTOR_NAME}-")
    )


def classifica_connectors(
    quantos: int, estados_connector: list[str], tasks: list[dict[str, Any]]
) -> tuple[str, str]:
    """
    Veredito único a partir do estado dos connectors e da saúde das tasks.

    É a TASK que move dado: um connector RUNNING com todas as tasks FAILED
    precisa ser reportado como FAILED, senão a coluna fica verde com o pipeline
    parado. Função pura, para poder ser testada sem Kafka.
    """
    falhas = [t for t in tasks if t.get("state") == "FAILED"]
    rodando = [t for t in tasks if t.get("state") == "RUNNING"]
    sufixo = f"{quantos} connector(s), {len(tasks)} task(s)"

    if falhas and not rodando:
        return "FAILED", f"{sufixo} — todas FAILED, use Reiniciar"
    if falhas:
        return "DEGRADADO", f"{sufixo} — {len(falhas)} FAILED, use Reiniciar"
    if not tasks:
        return "SEM_TASK", f"{sufixo} — nenhuma task ativa"
    if any(e != "RUNNING" for e in estados_connector):
        return "DEGRADADO", f"{sufixo} — connector em {', '.join(sorted(set(estados_connector)))}"
    return "RUNNING", f"{sufixo}; {config.CONNECT_URL}"


def _connector_status_sync() -> dict[str, Any]:
    """
    Estado agregado dos connectors da PoV — I/O de rede SÍNCRONO (`requests`).

    Chame sempre via `asyncio.to_thread` a partir de um `async def` (nunca
    direto de dentro de uma rota assíncrona) — mesmo padrão já usado alhures
    neste arquivo. `preflight_checks()`, abaixo, é `async def` justamente para
    tornar isso estrutural em vez de depender da assinatura do chamador.

    Com o consumo particionado existe mais de um connector publicando no mesmo
    tópico; a coluna precisa de UM veredito. E o estado é rebaixado pela saúde
    das TASKS: um connector RUNNING com todas as tasks FAILED pintava a coluna
    de verde com o pipeline parado.
    """
    import requests

    with requests.Session() as sessao:
        nomes = _connectores_do_showcase(sessao)
        if not nomes:
            return {
                "estado": "nao_configurado",
                "detalhe": f"nenhum connector '{config.CONNECTOR_NAME}*' em {config.CONNECT_URL}",
                "tasks": [],
                "connectors": 0,
            }

        tasks: list[dict[str, Any]] = []
        estados_connector: list[str] = []
        for nome in nomes:
            resp = sessao.get(f"{config.CONNECT_URL.rstrip('/')}/connectors/{nome}/status", timeout=3)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            body = resp.json()
            estados_connector.append(body.get("connector", {}).get("state", "DESCONHECIDO"))
            for t in body.get("tasks", []):
                tasks.append({
                    "id": f"{nome}#{t.get('id')}",
                    "state": t.get("state"),
                    "trace": (t.get("trace") or "")[:200],
                })

    estado, detalhe = classifica_connectors(len(nomes), estados_connector, tasks)
    return {"estado": estado, "detalhe": detalhe, "tasks": tasks, "connectors": len(nomes)}


def _connector_restart_sync() -> dict[str, Any]:
    """Reinicia connector e tasks. Uma task morta (queda de rede, restart do
    cluster) não se recupera sozinha — e o connector segue dizendo RUNNING."""
    import requests

    with requests.Session() as sessao:
        nomes = _connectores_do_showcase(sessao)
        reiniciados = 0
        for nome in nomes:
            resp = sessao.post(
                f"{config.CONNECT_URL.rstrip('/')}/connectors/{nome}/restart?includeTasks=true&onlyFailed=false",
                timeout=10,
            )
            if resp.status_code < 400:
                reiniciados += 1
    if not reiniciados:
        return {"reiniciado": False, "detalhe": "nenhum connector reiniciado"}
    return {"reiniciado": True, "detalhe": f"{reiniciados} connector(s) e suas tasks reiniciados"}


# ---------------------------------------------------------------------------
# Injeção de falha — a parte da demo que vale mais que os painéis verdes
#
# Reconciliação fechando no caminho feliz não prova recuperação: prova que nada
# deu errado. Estes dois endpoints derrubam o que dá para derrubar em segurança
# e deixam a própria reconciliação responder se houve perda.
# ---------------------------------------------------------------------------
def _connector_derrubar_sync(segundos: float) -> dict[str, Any]:
    """
    Para o connector e o traz de volta depois de `segundos`.

    Parar não apaga o offset: o resume token fica no tópico connect-offsets, e
    ao voltar o connector retoma do ponto onde estava. Tudo o que foi gravado no
    Atlas durante a parada é entregue depois — é exatamente isso que a
    reconciliação tem de mostrar fechando.
    """
    import requests

    with requests.Session() as sessao:
        nomes = _connectores_do_showcase(sessao)
        if not nomes:
            return {"derrubado": False, "detalhe": "nenhum connector do showcase encontrado"}
        for nome in nomes:
            sessao.put(f"{config.CONNECT_URL.rstrip('/')}/connectors/{nome}/stop", timeout=10)
        time.sleep(max(1.0, min(segundos, 30.0)))
        for nome in nomes:
            sessao.put(f"{config.CONNECT_URL.rstrip('/')}/connectors/{nome}/resume", timeout=10)
    return {
        "derrubado": True,
        "segundos": round(max(1.0, min(segundos, 30.0)), 1),
        "detalhe": f"{len(nomes)} connector(s) parado(s) e retomado(s) pelo offset guardado",
    }


class FalhaConnector(BaseModel):
    segundos: float = Field(default=8, ge=1, le=30)


@router.get("/kafka/status")
async def kafka_status():
    kafka_consumer.ensure_started()
    try:
        connector = await asyncio.to_thread(_connector_status_sync)
    except Exception as exc:  # noqa: BLE001 - Connect fora do ar é estado esperado da demo
        connector = {
            "estado": "nao_configurado",
            "detalhe": f"Kafka Connect indisponível em {config.CONNECT_URL} ({type(exc).__name__})",
            "tasks": [],
        }
    return {
        "connector": {"nome": config.CONNECTOR_NAME, **connector},
        "particoes_consumo": config.CS_PARTICOES,
        "consumidor": {
            "estado": kafka_consumer.estado,
            "detalhe": kafka_consumer.detalhe,
            "mensagens": kafka_consumer.messages,
            "offset_atual": kafka_consumer.last_offset,
            "group_id": config.KAFKA_CONSUMER_GROUP,
            "offset_persistente": True,
        },
        "topico": config.TOPIC,
        "brokers": config.KAFKA_BROKERS,
        "connect_url": config.CONNECT_URL,
    }


@router.post("/kafka/restart")
async def kafka_restart():
    try:
        return await asyncio.to_thread(_connector_restart_sync)
    except Exception as exc:  # noqa: BLE001 - Connect fora do ar é estado esperado
        raise HTTPException(status_code=409, detail=f"Kafka Connect indisponível ({type(exc).__name__}).") from exc


@router.post("/kafka/consumer/restart")
async def kafka_consumer_restart():
    """Reinicia o observador mantendo o consumer group e seus offsets."""
    await kafka_consumer.restart()
    return {
        "reiniciado": True,
        "group_id": config.KAFKA_CONSUMER_GROUP,
        "mensagem": "Consumidor reaberto com o mesmo group.id; reentregas seguem visíveis na reconciliação.",
    }


@router.get("/kafka")
async def kafka_sse(request: Request):
    kafka_consumer.ensure_started()
    hello = {
        "type": "hello",
        "topico": config.TOPIC,
        "estado": kafka_consumer.estado,
        "detalhe": kafka_consumer.detalhe,
        "mensagens": kafka_consumer.messages,
    }
    return comum._sse_response(request, metricas.hub_kafka, hello)
