"""Gerador de carga e as rotas /generator/*."""

from __future__ import annotations

import asyncio
import logging
import math
import threading
import time
import uuid
from datetime import datetime, timedelta
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel, Field
from pymongo.errors import PyMongoError

from . import atlas_admin, comum, conexao, config, diagnostico, metricas, sintetico

logger = logging.getLogger("showcase.streaming")
router = APIRouter()

class Generator:
    """
    Task asyncio que insere em micro-batches a cada 100 ms; o TPS exibido é o
    MEDIDO (janela deslizante de 5 s), nunca o pedido.

    O insert_many roda numa thread e NÃO é aguardado dentro do tick: um
    round-trip ao Atlas custa mais que os 100 ms do tick, então esperar por ele
    derrubaria o TPS efetivo. Os batches em voo são limitados por MAX_INFLIGHT —
    ao atingir o teto, os documentos voltam para o carry (backpressure) em vez
    de acumular tasks indefinidamente.
    """

    TICK_S = 0.1
    MAX_INFLIGHT = 16

    def __init__(self) -> None:
        self.task: asyncio.Task | None = None
        self.tps_alvo = 0
        self.inserted = 0
        self.started_at: datetime | None = None
        self.run_id: str | None = None
        self.duration_s: int | None = None
        self.ends_at: datetime | None = None
        self._auto_stop_task: asyncio.Task | None = None
        self.stopping = False
        self._stop_depth = 0
        # Escritas que falharam mesmo depois da retentativa do driver. É a
        # evidência quantitativa do failover: o número costuma ser 0.
        self.write_errors = 0
        self.modo = config.MODO_ESCRITA_PADRAO
        self.workers_ativos = 0
        self._sequence = 0
        self._recent: list[tuple[float, int]] = []   # (monotonic, docs) p/ TPS medido
        self.tps_pico = 0.0                          # maior TPS observado na execução
        self._start_mono: float | None = None
        self._lock = threading.Lock()                # _recent/_inserted são tocados pelas threads de insert
        self._inflight: set[asyncio.Task] = set()
        self.escritas_pendentes_no_stop = 0          # passaram do teto do Parar

    @property
    def running(self) -> bool:
        return self.task is not None and not self.task.done()

    def _record(self, docs: int) -> None:
        with self._lock:
            agora = time.monotonic()
            self.inserted += docs
            self._recent.append((agora, docs))
            # O pico é apurado AQUI, na escrita, e não em measured_tps(): aquele
            # só roda quando alguém consulta o status, então uma execução sem
            # ninguém na tela terminava com pico 0 e o painel de custo comparava
            # a CPU do cluster com TPS nenhum. A evidência não pode depender de
            # haver um espectador.
            inicio = self._start_mono
            if inicio is not None:
                recentes = [(t, n) for t, n in self._recent if t >= agora - self.JANELA_TPS_S]
                janela = min(self.JANELA_TPS_S, max(agora - inicio, 0.001))
                tps = round(sum(n for _, n in recentes) / janela, 1)
                if tps > self.tps_pico:
                    self.tps_pico = tps

    JANELA_TPS_S = 5.0

    def measured_tps(self) -> float:
        # Janela FIXA de 5 s: dividir pelo intervalo entre a primeira e a última
        # amostra dava números absurdos (1,8 M TPS) quando sobravam duas marcas
        # quase simultâneas no deque.
        agora = time.monotonic()
        cutoff = agora - self.JANELA_TPS_S
        with self._lock:
            self._recent = [(t, n) for t, n in self._recent if t >= cutoff]
            docs = sum(n for _, n in self._recent)
            inicio = self._start_mono
        if not docs or inicio is None:
            return 0.0
        janela = min(self.JANELA_TPS_S, max(agora - inicio, 0.001))
        return round(docs / janela, 1)

    async def start(self, tps: int, duration_s: int | None = None,
                    modo: str | None = None) -> None:
        await asyncio.to_thread(conexao._ensure_indexes)
        if self._auto_stop_task and not self._auto_stop_task.done():
            return
        if modo in ("individual", "lote"):
            self.modo = modo
        self.tps_alvo = tps
        if self.running:
            return                                    # já rodando: só ajusta o TPS
        self.started_at = comum._now()
        self.run_id = f"pix-{self.started_at:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
        self._sequence = 0
        self._recent = []
        self.tps_pico = 0.0
        self._start_mono = time.monotonic()
        metricas.meter_write_ack.reset()
        # Definido aqui, e não em `_run_individual`: a resposta do /start é
        # enviada antes da task entrar em execução, e reportava workers=0.
        self.workers_ativos = self._workers_para(tps) if self.modo == "individual" else 0
        await asyncio.to_thread(metricas.ingestao_servidor.marcar_inicio)
        self.duration_s = duration_s
        self.ends_at = self.started_at + timedelta(seconds=duration_s) if duration_s else None
        self.task = asyncio.create_task(self._run())
        self.task.add_done_callback(self._fim_da_execucao)
        if duration_s:
            self._auto_stop_task = asyncio.create_task(self._stop_after(duration_s))

    @staticmethod
    def _fim_da_execucao(task: asyncio.Task) -> None:
        # Sem isto, uma execução que morre com erro some em silêncio: o status
        # só mostra `running: false` e o motivo aparece no log apenas no GC.
        if not task.cancelled() and task.exception() is not None:
            logger.error("Gerador PIX encerrou com erro", exc_info=task.exception())

    def estender(self, segundos: int) -> datetime | None:
        """Empurra o fim da execução, mantendo o auto-stop coerente.

        Uma eleição de primary leva mais que a janela de 30 s da demo: sem
        esticar a carga, o `stop` automático fecharia a execução no meio do
        evento e a retomada seria demonstrada com o gerador já parado — o que
        não prova nada.
        """
        if not self.running or not self.ends_at:
            return self.ends_at
        self.ends_at = self.ends_at + timedelta(seconds=segundos)
        self.duration_s = (self.duration_s or 0) + segundos
        restante = (self.ends_at - comum._now()).total_seconds()
        if self._auto_stop_task and not self._auto_stop_task.done():
            self._auto_stop_task.cancel()
        self._auto_stop_task = asyncio.create_task(self._stop_after(max(1, int(restante))))
        return self.ends_at

    async def _stop_after(self, duration_s: int) -> None:
        current = asyncio.current_task()
        try:
            await asyncio.sleep(duration_s)
            await self.stop(advance_watermark=True, from_timer=True)
        except asyncio.CancelledError:
            pass
        finally:
            if self._auto_stop_task is current:
                self._auto_stop_task = None

    async def stop(self, advance_watermark: bool = False, from_timer: bool = False) -> None:
        # `stopping` é sinalizado aqui, e não só no timer: o Parar manual passa
        # pela mesma espera de watermark (ASP_WATERMARK_FLUSH_S) e a UI precisa
        # mostrar "fechando janelas" nos dois caminhos, não apenas no automático.
        #
        # O contador existe porque o Parar manual cancela o timer e o aguarda:
        # um `stopping = False` simples no fim do stop do timer apagaria o sinal
        # no meio do stop manual, que é justamente o mais longo.
        self._stop_depth += 1
        self.stopping = True
        try:
            await self._stop(advance_watermark=advance_watermark, from_timer=from_timer)
        finally:
            self._stop_depth -= 1
            if self._stop_depth <= 0:
                self._stop_depth = 0
                self.stopping = False

    async def _stop(self, advance_watermark: bool = False, from_timer: bool = False) -> None:
        if not from_timer:
            timer, self._auto_stop_task = self._auto_stop_task, None
            if timer and not timer.done():
                timer.cancel()
                try:
                    await timer
                except asyncio.CancelledError:
                    pass
        task, self.task = self.task, None
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        # asyncio.to_thread não interrompe um insert_many já iniciado. Esperar
        # os batches evita que /reset apague a coleção e um insert atrasado
        # volte a preenchê-la logo depois.
        await self._aguardar_em_voo()
        self.tps_alvo = 0
        if advance_watermark and config.ASP_ENABLED and self.run_id and self.inserted:
            # Em event time, fonte ociosa nao fecha a ultima janela. O marcador
            # usa outro run_id, portanto avanca o watermark sem entrar na
            # reconciliacao da execucao que acabou de ser demonstrada.
            await asyncio.sleep(config.ASP_WATERMARK_FLUSH_S)
            marcador = sintetico._new_transacao(config.ASP_WATERMARK_RUN_ID, 0)
            marcador["controle_demo"] = "avancar_watermark"
            try:
                await asyncio.to_thread(conexao.sdb[config.COL_TX].insert_one, marcador)
            except PyMongoError:
                logger.exception("Falha ao inserir marcador de fechamento da janela ASP")

    async def _aguardar_em_voo(self, limite_s: float | None = None) -> int:
        """Espera as escritas em voo, com teto. Devolve quantas ficaram pendentes.

        O teto existe porque um socket travado prenderia o Parar e o /reset para
        sempre. O que passar do teto não some em silêncio: fica em
        `escritas_pendentes_no_stop` (exposto no status) e no log.
        """
        if not self._inflight:
            self.escritas_pendentes_no_stop = 0
            return 0
        _feitas, pendentes = await asyncio.wait(
            list(self._inflight), timeout=config.STOP_ESPERA_S if limite_s is None else limite_s
        )
        self.escritas_pendentes_no_stop = len(pendentes)
        if pendentes:
            logger.warning("Parar: %d escrita(s) ainda em voo após %.0f s; seguem sem contagem",
                           len(pendentes), config.STOP_ESPERA_S if limite_s is None else limite_s)
        return len(pendentes)

    def _registrar_em_voo(self, tarefa: asyncio.Future) -> None:
        self._inflight.add(tarefa)
        tarefa.add_done_callback(self._fim_em_voo)

    def _fim_em_voo(self, tarefa: asyncio.Future) -> None:
        self._inflight.discard(tarefa)
        # Consome a exceção: no Parar ninguém mais aguarda a task, e o asyncio
        # registraria "Task exception was never retrieved". O erro já foi contado.
        if not tarefa.cancelled():
            tarefa.exception()

    def reset_counters(self) -> None:
        with self._lock:
            self.inserted = 0
            self._recent = []
            self._start_mono = time.monotonic()
        self.run_id = None
        self.started_at = None
        self.duration_s = None
        self.ends_at = None
        self.tps_pico = 0.0
        self._sequence = 0
        self.write_errors = 0
        metricas.meter_write_ack.reset()

    def _insert_batch(self, docs: list[dict[str, Any]]) -> None:
        """
        Roda na thread: carimba `ts`, insere e contabiliza no mesmo passo.

        O carimbo fica aqui, e não na geração do documento, porque `ts` é a
        origem da latência ponta a ponta exibida nas três colunas. Carimbar na
        geração incluiria o tempo de fila do próprio gerador na conta e a
        latência medida deixaria de ser a do caminho de entrega.

        Contabilizar aqui também garante que um cancelamento do gerador nunca
        perca a contagem de um batch já gravado.
        """
        agora = comum._now()
        for doc in docs:
            doc["ts"] = agora
        inicio_ack = time.monotonic()
        conexao.sdb[config.COL_TX].insert_many(docs, ordered=False)
        metricas.meter_write_ack.record((time.monotonic() - inicio_ack) * 1000)
        self._record(len(docs))

    async def _batch(self, docs: list[dict[str, Any]]) -> None:
        try:
            await asyncio.to_thread(self._insert_batch, docs)
        except PyMongoError:
            self.write_errors += 1
            logger.exception("Falha ao inserir micro-batch do gerador")

    # ── Modo PIX individual ────────────────────────────────────────────────
    #
    # A escrita usa o driver ASSÍNCRONO. Com `asyncio.to_thread(insert_one)`
    # cada PIX ocupava uma thread do pool, e como o mesmo processo mantém os
    # quatro cursores de change stream, o consumidor Kafka e os polls da tela,
    # o GIL travava a vazão em ~1.000 TPS. Medido lado a lado, 1 insert = 1 PIX
    # nos dois casos: to_thread ~1.000 TPS, async 1.829 TPS (p50 17,7 ms).
    #
    # O gargalo nunca foi o Atlas: durante 1.000 TPS o servidor ingeria cada
    # PIX em 3,07 ms usando 157 de 3.000 conexões.
    #
    # Um PIX de verdade chega sozinho, não em lote de 800. Neste modo cada
    # transação é um `insert_one`, o que torna a demonstração fiel e — mais
    # importante para a conversa com a squad — faz `opLatencies.writes` medir
    # UMA transação por comando, em vez de um micro-batch inteiro.
    #
    # Isto só é viável com o cluster na mesma região: a 148 ms de RTT cada
    # conexão sustentava ~6,7 escritas/s e o teto ficava em ~260 TPS. A 7,4 ms
    # o mesmo cliente passa de 2.300 TPS, acima do marco de 1.000 TPS do PIX.
    #
    # O paralelismo é deliberadamente modesto: acima de ~50 threads o gargalo
    # vira o CPython (GIL + encoding BSON) e a vazão CAI enquanto o p95 explode
    # (medido: 50 → 2.376 TPS/p95 34 ms; 600 → 2.041 TPS/p95 2.038 ms).
    # Com I/O assíncrono a "concorrência" é barata: são corrotinas, não threads.
    # O teto medido fica perto de 200 em voo; acima disso a vazão para de subir
    # e só o p95 piora, porque o custo passa a ser encoding BSON no event loop.
    WORKERS_MAX = 200
    # Custo de UMA escrita confirmada, não o RTT puro: o ACK medido em sa-east-1
    # com os três consumidores ativos fica perto de 15-18 ms (o ping sozinho dá
    # 7,4 ms). Dimensionar pelo RTT entregava 70% do alvo.
    CUSTO_ESCRITA_S = 0.020

    def _workers_para(self, tps: int) -> int:
        """Corrotinas suficientes para o alvo, sem passar do ponto de contenção."""
        necessarios = math.ceil(tps * self.CUSTO_ESCRITA_S) + 1
        return max(2, min(self.WORKERS_MAX, necessarios))

    async def _gravar_um(self, doc: dict[str, Any]) -> None:
        doc["ts"] = comum._now()
        inicio = time.monotonic()
        try:
            await conexao.acol_tx().insert_one(doc)
        except Exception:
            # Contado aqui, dentro da task blindada, e não em quem a aguarda: no
            # Parar, quem aguardava já foi cancelado e o erro se perderia.
            # `Exception`, não só PyMongoError: numa eleição real o driver
            # assíncrono deixou escapar `TimeoutError` do socket.
            self.write_errors += 1
            raise
        metricas.meter_write_ack.record((time.monotonic() - inicio) * 1000)
        self._record(1)

    async def _insert_um(self, doc: dict[str, Any]) -> None:
        """
        Uma escrita que sobrevive ao Parar.

        O Parar cancela as corrotinas dos workers. Sem a blindagem, o cancelamento
        caía no meio do `insert_one`: o Atlas confirmava a escrita, mas `_record`
        nunca rodava e o contador "Inseridos" ficava abaixo da coleção (medido:
        87 na tela, 92 no banco, com 5 workers). A task fica em `_inflight`, e
        `_stop` aguarda o fim dela, como já fazia com os lotes.
        """
        tarefa = asyncio.ensure_future(self._gravar_um(doc))
        self._registrar_em_voo(tarefa)
        await asyncio.shield(tarefa)

    async def _worker_individual(self, intervalo_s: float) -> None:
        """Uma corrotina: insere e espera o bastante para manter a taxa."""
        proximo = time.monotonic()
        while True:
            with self._lock:
                seq = self._sequence
                self._sequence += 1
            doc = sintetico._new_transacao(self.run_id or "execucao-local", seq)
            try:
                await self._insert_um(doc)
            except Exception:
                # Durante uma eleição de primary o driver reabsorve a escrita
                # sozinho (retryWrites). O que chega aqui é o que nem a
                # retentativa salvou: conta como erro e some do fluxo, sem ser
                # persistido — a reconciliação compara contra o que está na
                # coleção, então continua fechando. `_gravar_um` já contou o erro.
                # Qualquer `Exception` (não só PyMongoError): um worker que morre
                # derruba o gather e a execução se declarava parada com os demais
                # ainda gravando.
                logger.exception("Falha ao inserir PIX individual")
            proximo += intervalo_s
            await asyncio.sleep(max(0.0, proximo - time.monotonic()))

    async def _run_individual(self) -> None:
        workers = self.workers_ativos or self._workers_para(self.tps_alvo)
        intervalo = workers / max(self.tps_alvo, 1)
        tarefas = [asyncio.create_task(self._worker_individual(intervalo))
                   for _ in range(workers)]
        try:
            await asyncio.gather(*tarefas)
        finally:
            # Em QUALQUER saída, não só no cancelamento: se um worker morrer, o
            # gather propaga o erro, a execução passa a "parada" e o Parar não
            # alcança mais os outros — que seguiriam gravando sem fim (medido no
            # Atlas durante um failover: ~110 escritas/s depois do fim previsto).
            for t in tarefas:
                t.cancel()
            await asyncio.gather(*tarefas, return_exceptions=True)

    # Um par a cada ~6 s: perto o bastante para a demo de 30 s render vários
    # sinais, longe o bastante para não virar o fluxo dominante da tela.
    INTERVALO_PAR_S = 6.0

    async def _plantar_pares(self) -> None:
        """
        Injeta pares de impossible travel enquanto o gerador roda.

        Existe para a demo ter um sinal garantido no palco. Cada documento sai
        marcado com `origemSinal: "plantado"`, e a tela conta plantados e
        emergentes separadamente — a garantia não pode virar a evidência.
        """
        while True:
            await asyncio.sleep(self.INTERVALO_PAR_S)
            with self._lock:
                seq = self._sequence
                self._sequence += 2
            try:
                for doc in sintetico._par_impossivel(self.run_id or "execucao-local", seq):
                    await self._insert_um(doc)
            except PyMongoError:
                logger.exception("Falha ao inserir par de impossible travel")

    async def _run(self) -> None:
        pares = asyncio.create_task(self._plantar_pares()) if sintetico.CARTAO_PCT else None
        try:
            await self._run_modo()
        finally:
            if pares:
                pares.cancel()

    async def _run_modo(self) -> None:
        if self.modo == "individual":
            await self._run_individual()
            return
        carry = 0.0
        next_tick = time.monotonic()
        while True:
            carry += self.tps_alvo * self.TICK_S
            batch_size = int(carry)
            carry -= batch_size
            if batch_size > 0:
                if len(self._inflight) >= self.MAX_INFLIGHT:
                    # Devolve ao próximo tick, mas com TETO: sem isso o carry
                    # cresce sem limite enquanto o Atlas não acompanha e depois
                    # o gerador dispara uma rajada bem acima do alvo pedido.
                    carry = min(carry + batch_size, self.tps_alvo * self.TICK_S * 2)
                else:
                    inicio = self._sequence
                    self._sequence += batch_size
                    docs = [
                        sintetico._new_transacao(self.run_id or "execucao-local", inicio + i)
                        for i in range(batch_size)
                    ]
                    task = asyncio.create_task(self._batch(docs))
                    self._registrar_em_voo(task)
            next_tick += self.TICK_S
            await asyncio.sleep(max(0.0, next_tick - time.monotonic()))


generator = Generator()


class GeneratorStart(BaseModel):
    tps: int = Field(default=config.DEMO_TPS_DEFAULT, ge=1, le=config.TPS_MAX)
    duration_s: int = Field(default=config.DEMO_DURATION_DEFAULT_S, ge=10, le=120)
    # "individual" = 1 insert por PIX (fiel ao fluxo de um banco, e o que faz
    # opLatencies medir uma transação). "lote" = micro-batches, necessário só
    # para volumes que o modo individual não alcança do cliente Python.
    modo: str = Field(default=config.MODO_ESCRITA_PADRAO, pattern="^(individual|lote)$")


@router.post("/generator/start")
async def generator_start(body: GeneratorStart):
    await generator.start(body.tps, body.duration_s, body.modo)
    return {
        "running": True,
        "run_id": generator.run_id,
        "tps_alvo": generator.tps_alvo,
        "duration_s": generator.duration_s,
        "modo": generator.modo,
        "workers": generator.workers_ativos,
        "ends_at": generator.ends_at.isoformat() if generator.ends_at else None,
        "colecao": f"{config.STREAM_DB}.{config.COL_TX}",
    }


@router.post("/generator/stop")
async def generator_stop():
    await generator.stop(advance_watermark=True)
    return {"running": False, "inseridos": generator.inserted}


@router.get("/generator/status")
async def generator_status():
    total = await asyncio.to_thread(conexao.sdb[config.COL_TX].estimated_document_count)
    medido = generator.measured_tps()
    write_ack = metricas.meter_write_ack.snapshot()
    return {
        "running": generator.running,
        "stopping": generator.stopping,
        "modo": generator.modo,
        "workers": generator.workers_ativos,
        "tps_alvo": generator.tps_alvo,
        "tps_medido": medido,
        "inseridos": generator.inserted,
        "docs_na_colecao": total,
        "colecao": f"{config.STREAM_DB}.{config.COL_TX}",
        "ttl_segundos": config.TTL_SECONDS,
        "ttl_ativo": True,
        "started_at": generator.started_at.isoformat() if generator.started_at else None,
        "duration_s": generator.duration_s,
        "ends_at": generator.ends_at.isoformat() if generator.ends_at else None,
        "run_id": generator.run_id,
        "write_ack": {
            "p50": write_ack["p50"],
            "p95": write_ack["p95"],
            "p99": write_ack["p99"],
            "amostras": write_ack["amostras"],
            "microbatches_s": write_ack["eventos_s"],
        },
        "ingestao_servidor": await asyncio.to_thread(metricas.ingestao_servidor.medir),
        "entrega": diagnostico._diagnostico_entrega(medido, write_ack),
        "escritas_rejeitadas": generator.write_errors,
        "escritas_pendentes_no_stop": generator.escritas_pendentes_no_stop,
        # Vai junto do status para a tela não abrir mais um poll só por causa
        # de um evento que dura dois minutos.
        "failover": atlas_admin.failover_tracker.snapshot(),
    }
