"""Hubs de eventos, medidores de latência e ingestão do servidor."""

from __future__ import annotations

import asyncio
import threading
import time
from collections import deque
from typing import Any

from pymongo.errors import PyMongoError

from database import client

# ---------------------------------------------------------------------------
# Hub de broadcast — uma fila por assinante SSE
# ---------------------------------------------------------------------------
class Hub:
    def __init__(self, maxsize: int = 500):
        self._subs: set[asyncio.Queue] = set()
        self._maxsize = maxsize

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=self._maxsize)
        self._subs.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subs.discard(q)

    @property
    def subscribers(self) -> int:
        return len(self._subs)

    def publish(self, payload: dict[str, Any]) -> None:
        for q in list(self._subs):
            if q.full():                     # assinante lento não pode travar o produtor
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            q.put_nowait(payload)

    def publish_threadsafe(self, loop: asyncio.AbstractEventLoop, payload: dict[str, Any]) -> None:
        loop.call_soon_threadsafe(self.publish, payload)


hub_cs = Hub()
hub_kafka = Hub()
hub_asp = Hub()


class Meter:
    """
    Vazão e percentis de latência a partir das medições reais de cada coluna.

    Percentis importam mais que a média para uma squad de plataforma: o p99 é o
    que aparece no SLA. Guardamos as últimas AMOSTRAS latências e os instantes
    dos últimos eventos (janela de 10 s) — memória constante, sem depender de
    biblioteca externa.
    """

    AMOSTRAS = 2_000
    JANELA_S = 10.0

    def __init__(self) -> None:
        self._lat: deque[float] = deque(maxlen=self.AMOSTRAS)
        self._marcas: deque[float] = deque(maxlen=100_000)
        self._lock = threading.Lock()

    def record(self, latency_ms: float | None) -> None:
        # record(), snapshot() e reset() podem vir de threads diferentes. O
        # mesmo lock evita iterar/ordenar um deque enquanto outro produtor o
        # altera; o trecho crítico contém apenas dois appends.
        with self._lock:
            self._marcas.append(time.monotonic())
            if latency_ms is not None:
                self._lat.append(latency_ms)

    def reset(self) -> None:
        with self._lock:
            self._lat.clear()
            self._marcas.clear()

    def snapshot(self) -> dict[str, Any]:
        agora = time.monotonic()
        with self._lock:
            while self._marcas and self._marcas[0] < agora - self.JANELA_S:
                self._marcas.popleft()
            eventos_s = round(len(self._marcas) / self.JANELA_S, 1)
            lat = sorted(self._lat)
        if not lat:
            return {"eventos_s": eventos_s, "p50": None, "p95": None, "p99": None, "amostras": 0}

        def pct(p: float) -> float:
            idx = min(len(lat) - 1, int(round((len(lat) - 1) * p)))
            return round(lat[idx], 1)

        return {
            "eventos_s": eventos_s,
            "p50": pct(0.50),
            "p95": pct(0.95),
            "p99": pct(0.99),
            "amostras": len(lat),
        }


meter_cs = Meter()
meter_leitura = Meter()
meter_kafka = Meter()
meter_asp = Meter()
# Tempo do insert_many até o ACK do Atlas. Uma amostra representa um
# micro-batch confirmado, não um evento de CDC; por isso a UI o apresenta fora
# das três colunas de propagação pós-commit.
meter_write_ack = Meter()


# ---------------------------------------------------------------------------
# Ingestão medida DENTRO do servidor
#
# `meter_write_ack` mede o round-trip do cliente e, com o cluster em us-east-1 e
# o gerador em São Paulo, carrega ~148 ms de rede que não são do MongoDB. Para
# responder "quanto tempo o Atlas leva para ingerir", a única fonte honesta é o
# próprio servidor: `serverStatus().opLatencies.writes` contabiliza a execução do
# comando no mongod, sem rede e sem a fila do cliente.
#
# O histograma é acumulado desde o boot, então o que vale é o DELTA entre o
# início e o fim da execução — caso contrário a demo mostraria a média de toda a
# vida do processo, não a da rodada.
#
# Uma amostra é um COMANDO, não um documento: um insert_many de 800 docs conta
# como uma escrita de latência alta. Por isso o payload separa as duas leituras
# e a UI nunca apresenta o número por comando como se fosse por transação.
# ---------------------------------------------------------------------------
def _oplatencies_writes() -> dict[str, Any] | None:
    """Lê opLatencies.writes com histograma. `None` quando indisponível."""
    try:
        status = client.admin.command("serverStatus", opLatencies={"histograms": True})
        w = (status.get("opLatencies") or {}).get("writes") or {}
    except PyMongoError:
        return None
    if "ops" not in w or "latency" not in w:
        return None
    hist = [(int(b.get("micros", 0)), int(b.get("count", 0))) for b in (w.get("histogram") or [])]
    return {"ops": int(w["ops"]), "latency_us": int(w["latency"]), "hist": hist}


def _percentis_do_histograma(buckets: list[tuple[int, int]]) -> dict[str, float | None]:
    """Percentis a partir dos buckets do mongod.

    O bucket dá a fronteira inferior da faixa, então o valor é uma cota
    inferior — declarada como aproximada na UI, nunca apresentada como medida
    exata.
    """
    total = sum(c for _, c in buckets)
    if total <= 0:
        return {"p50": None, "p95": None, "p99": None}
    saida: dict[str, float | None] = {}
    for rotulo, fracao in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99)):
        alvo, acumulado, valor = total * fracao, 0, None
        for micros, count in buckets:
            acumulado += count
            if acumulado >= alvo:
                valor = round(micros / 1000, 2)
                break
        saida[rotulo] = valor
    return saida


class IngestaoServidor:
    """Delta de opLatencies entre o início e o instante consultado."""

    def __init__(self) -> None:
        self._base: dict[str, Any] | None = None
        self._lock = threading.Lock()

    def marcar_inicio(self) -> None:
        base = _oplatencies_writes()
        with self._lock:
            self._base = base

    def medir(self) -> dict[str, Any]:
        with self._lock:
            base = self._base
        atual = _oplatencies_writes()
        if atual is None:
            return {"disponivel": False, "motivo": "serverStatus indisponível para este usuário"}
        if base is None:
            return {"disponivel": False, "motivo": "sem baseline: inicie uma execução"}

        ops = atual["ops"] - base["ops"]
        if ops <= 0:
            return {"disponivel": False, "motivo": "nenhuma escrita no intervalo"}

        us = atual["latency_us"] - base["latency_us"]
        antes = dict(base["hist"])
        delta = [(m, c - antes.get(m, 0)) for m, c in atual["hist"] if c - antes.get(m, 0) > 0]
        return {
            "disponivel": True,
            "fonte": "serverStatus.opLatencies.writes",
            "escopo": "todas as escritas do cluster durante a janela da execução, sem rede",
            "atribuicao": "representativa do PIX somente com workload isolado",
            "comandos": ops,
            "media_ms_por_comando": round(us / ops / 1000, 2),
            **_percentis_do_histograma(delta),
        }


ingestao_servidor = IngestaoServidor()
