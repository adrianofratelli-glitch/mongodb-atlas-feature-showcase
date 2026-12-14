"""Diagnóstico: entrega, cluster, oplog, leitura, folga, rede, preflight e /cenario."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime
from typing import Any

from fastapi import APIRouter
from pymongo.errors import PyMongoError

from database import client

from . import asp, changestream, conexao, config, gerador, kafka, limpeza, metricas, sintetico

router = APIRouter()

# Abaixo desta fração do alvo a entrega deixa de ser "quase o alvo" e passa a
# precisar de explicação na tela. 70% é onde uma variação normal de rede acaba e
# um gargalo começa.
ENTREGA_OK = 0.70
# Um round-trip acima disto domina o tempo de cada escrita: com um insert por
# PIX, o TPS entregue vira 1/RTT por worker, independentemente do cluster.
ACK_DOMINADO_POR_REDE_MS = 40.0


def _diagnostico_entrega(medido: float, write_ack: dict[str, Any]) -> dict[str, Any]:
    """Por que o TPS entregue ficou abaixo do alvo — dito pela própria tela.

    Sem isto, apresentar por VPN mostra "medido 64 · alvo 2.000" sem contexto, e
    a plateia lê capacidade do Atlas onde o gargalo é o round-trip do notebook
    que apresenta. O servidor mede as mesmas escritas em poucos milissegundos, e
    esse número já está ao lado; aqui fica apenas a atribuição do limite.
    """
    alvo = gerador.generator.tps_alvo or 0
    ack_p50 = write_ack.get("p50")
    if not alvo:
        # Fora de uma execução o alvo volta a zero e não há o que atribuir.
        return {"estado": "sem_execucao"}
    if medido >= alvo * ENTREGA_OK:
        return {
            "estado": "no_alvo",
            "fracao_do_alvo": round(medido / alvo, 3) if alvo else None,
            "limitador": None,
        }
    rede = ack_p50 is not None and ack_p50 >= ACK_DOMINADO_POR_REDE_MS
    return {
        "estado": "abaixo_do_alvo",
        "fracao_do_alvo": round(medido / alvo, 3) if alvo else None,
        "limitador": "rede_do_apresentador" if rede else "cliente_local",
        "ack_p50_ms": ack_p50,
        "detalhe": (
            f"O ACK do cliente está em {ack_p50:.0f} ms: com um insert por PIX, cada worker "
            f"entrega no máximo {1000 / ack_p50:.1f} escritas/s, e o teto da carga passa a ser o "
            f"round-trip até o cluster — não o Atlas, que gravou as mesmas escritas em poucos "
            f"milissegundos. Rede corporativa, VPN ou saída por outra região reproduzem isto."
            if rede else
            "A carga não atingiu o alvo por limite do processo gerador local (CPU do notebook "
            "que apresenta), não por limite do cluster. O tempo medido pelo servidor está ao lado."
        ),
    }


_cluster_cache: dict[str, Any] = {"ts": 0.0, "dados": None}


def _cluster_info_sync() -> dict[str, Any]:
    """
    Tier REAL do cluster, lido da Admin API (cache de 60 s).

    O cluster desta PoV tem auto-scaling M20↔M30 com scale-down: parado, ele
    volta sozinho para M20. Exibir um tier fixo do .env faria a tela anunciar
    M30 rodando em M20 — e a demo pode começar no tier menor e escalar no meio.

    A PoV é calibrada para rodar inteira no tier de entrada; `escalou` marca
    quando ela saiu dele, que é sinal de custo a investigar.
    """
    agora = time.monotonic()
    if _cluster_cache["dados"] and agora - _cluster_cache["ts"] < 60:
        return _cluster_cache["dados"]

    if not config.settings.atlas_configured:
        return {"tier": config.CLUSTER_TIER, "fonte": "env", "autoscaling": None, "escalou": None}

    import requests
    from requests.auth import HTTPDigestAuth

    try:
        resp = requests.get(
            f"https://cloud.mongodb.com/api/atlas/v2/groups/{config.settings.atlas_project_id}"
            f"/clusters/{config.settings.atlas_cluster}",
            auth=HTTPDigestAuth(config.settings.atlas_public_key, config.settings.atlas_private_key),
            headers={"Accept": "application/vnd.atlas.2025-03-12+json"},
            timeout=8,
        )
        resp.raise_for_status()
        corpo = resp.json()
        rc = corpo["replicationSpecs"][0]["regionConfigs"][0]
        tier = rc["electableSpecs"]["instanceSize"]
        auto = (rc.get("autoScaling") or {}).get("compute") or {}
        maximo = auto.get("maxInstanceSize")
        minimo = auto.get("minInstanceSize")
        dados = {
            "tier": tier,
            "fonte": "atlas",
            "estado": corpo.get("stateName"),
            "autoscaling": {
                "ativo": bool(auto.get("enabled")),
                "min": minimo,
                "max": maximo,
            } if auto else None,
            # "escalou" = o cluster saiu do tier de entrada do auto-scaling.
            #
            # Versões anteriores expunham o inverso ("aquecido": já está no tier
            # máximo) e o preflight tratava isso como pré-requisito da demo —
            # mandava rodar carga até subir de tier. A PoV é calibrada para
            # rodar inteira no tier de entrada; subir virou sinal de alerta, não
            # de prontidão.
            "escalou": (tier != minimo) if (auto.get("enabled") and minimo) else False,
        }
    except Exception as exc:  # noqa: BLE001 - Admin API é opcional
        dados = {"tier": config.CLUSTER_TIER, "fonte": f"env ({type(exc).__name__})",
                 "autoscaling": None, "escalou": None}

    _cluster_cache.update(ts=agora, dados=dados)
    return dados


def _perfil_medido(amostra: int = 20_000) -> dict[str, Any]:
    """
    Percentis de valor MEDIDOS sobre uma amostra da coleção.

    Ticket médio sozinho engana num fluxo assimétrico: mediana e p99 é que
    mostram o formato. Isto é medição, não premissa — roda $percentile de
    verdade sobre o que o gerador escreveu.
    """
    pipeline = [
        {"$sample": {"size": amostra}},
        {"$group": {
            "_id": None,
            "n": {"$sum": 1},
            "media": {"$avg": {"$toDouble": "$valor"}},
            "total": {"$sum": {"$toDouble": "$valor"}},
            "percentis": {"$percentile": {
                "input": {"$toDouble": "$valor"},
                "p": [0.5, 0.9, 0.99],
                "method": "approximate",
            }},
        }},
    ]
    docs = list(conexao.sdb[config.COL_TX].aggregate(pipeline))
    if not docs:
        return {"amostra": 0}
    d = docs[0]
    p50, p90, p99 = (d.get("percentis") or [None, None, None])[:3]
    return {
        "amostra": d["n"],
        "mediana": round(p50, 2) if p50 is not None else None,
        "p90": round(p90, 2) if p90 is not None else None,
        "p99": round(p99, 2) if p99 is not None else None,
        "media": round(d["media"], 2) if d.get("media") else None,
    }


@router.get("/perfil-valores")
async def perfil_valores():
    medido = await asyncio.to_thread(_perfil_medido)
    return {
        "medido": medido,
        "premissa": {
            "perfil": sintetico.PERFIL_ATIVO,
            "perfis_disponiveis": sorted(sintetico.PERFIS_VALORES),
            "tipos": [{"tipo": t, "peso_pct": p} for t, p in sintetico.PERFIL_TIPOS],
            "faixas": {
                tipo: [{"peso": f[0], "min": f[1], "max": f[2]} for f in faixas]
                for tipo, faixas in sintetico.PERFIL_VALORES.items()
            },
            "nota": "A distribuição de valores é uma PREMISSA calibrada para se parecer com "
                    "o PIX: muita transferência pequena e cauda longa. Os percentis ao lado "
                    "são MEDIDOS sobre a coleção real.",
        },
    }


_oplog_cache: dict[str, Any] = {"ts": 0.0, "dados": None}


def _oplog_janela() -> dict[str, Any]:
    """
    Janela de retenção do oplog, em minutos.

    É o LIMITE OPERACIONAL da garantia do resume token: ele recupera uma queda
    do consumidor apenas enquanto o ponto de retomada ainda estiver no oplog.
    Sem este número, "recupera tudo" é uma promessa sem prazo — e é a primeira
    pergunta de quem opera pagamento ("e se cair 4 horas no domingo?").
    """
    agora = time.monotonic()
    if _oplog_cache["dados"] and agora - _oplog_cache["ts"] < 30:
        return _oplog_cache["dados"]

    dados: dict[str, Any] = {"janela_min": None, "detalhe": None}
    try:
        oplog = client["local"]["oplog.rs"]
        primeiro = next(oplog.find({}, {"ts": 1}).sort("$natural", 1).limit(1), None)
        ultimo = next(oplog.find({}, {"ts": 1}).sort("$natural", -1).limit(1), None)
        if primeiro and ultimo:
            segundos = ultimo["ts"].time - primeiro["ts"].time
            dados["janela_min"] = round(segundos / 60, 1)
        trunc = client.admin.command("serverStatus").get("oplogTruncation") or {}
        retencao = trunc.get("oplogMinRetentionHours")
        dados["retencao_minima_h"] = retencao
        dados["detalhe"] = (
            f"retenção mínima configurada: {retencao}h" if retencao
            else "sem retenção mínima configurada — a janela varia com o volume de escrita"
        )
    except PyMongoError as exc:
        dados["detalhe"] = f"oplog não legível ({type(exc).__name__})"

    _oplog_cache.update(ts=agora, dados=dados)
    return dados


class SondaLeitura:
    """
    Consulta pontual de UMA transação enquanto o cluster está sob escrita.

    A vazão isolada não responde à pergunta operacional: "enquanto o fluxo
    contínuo grava, meu app consulta uma transação em quanto tempo?". A sonda
    faz find_one por endToEndId (índice único), do mesmo
    processo, e mede.
    """

    INTERVALO_S = 0.25

    def __init__(self) -> None:
        self.task: asyncio.Task | None = None
        self.consultas = 0
        self.erros = 0

    @property
    def running(self) -> bool:
        return self.task is not None and not self.task.done()

    def ensure_started(self) -> None:
        if not self.running:
            self.task = asyncio.create_task(self._run())

    def reset_counters(self) -> None:
        self.consultas = 0
        self.erros = 0
        metricas.meter_leitura.reset()

    def _consulta(self, e2e: str) -> float | None:
        inicio = time.perf_counter()
        try:
            achado = conexao.sdb[config.COL_TX].find_one({"endToEndId": e2e}, {"_id": 1})
        except PyMongoError:
            self.erros += 1
            return None
        if achado is None:
            return None
        return (time.perf_counter() - inicio) * 1000

    async def _run(self) -> None:
        while True:
            e2e = changestream.cs_worker.um_e2e_recente()
            if e2e:
                ms = await asyncio.to_thread(self._consulta, e2e)
                if ms is not None:
                    self.consultas += 1
                    metricas.meter_leitura.record(ms)
            await asyncio.sleep(self.INTERVALO_S)


sonda_leitura = SondaLeitura()


@router.get("/leitura")
async def leitura():
    """Latência de consulta pontual medida enquanto o gerador escreve."""
    sonda_leitura.ensure_started()
    return {
        "ativa": sonda_leitura.running,
        "consultas": sonda_leitura.consultas,
        "erros": sonda_leitura.erros,
        "colecao": f"{config.STREAM_DB}.{config.COL_TX}",
        "indice": "endToEndId_unique",
        **metricas.meter_leitura.snapshot(),
    }


@router.get("/oplog")
async def oplog():
    return await asyncio.to_thread(_oplog_janela)


@router.get("/cluster")
async def cluster():
    return await asyncio.to_thread(_cluster_info_sync)


# Acima disto o cluster deixa de ser espectador da carga e passa a ser parte da
# conta. Abaixo, dizer "o gargalo não é o Atlas" é medição, não retórica.
CPU_COM_FOLGA_PCT = 30.0
# A partir daqui o tier vira o próximo assunto: ainda há folga, mas a curva já é
# do cluster e não adianta procurar o limite no gerador.
CPU_TIER_EM_DISCUSSAO_PCT = 70.0
_folga_cache: dict[str, Any] = {"ts": 0.0, "dados": None}

# Métricas de processo lidas da Admin API. Nomes divergem entre versões da API e
# entre tiers; pedir uma lista e tolerar ausência evita que uma métrica
# renomeada derrube o painel inteiro.
#
# OPCOUNTER_INSERT fica de fora do veredito de propósito: numa carga de
# insert_many ele volta zerado (o contador segue outro caminho), e um número que
# lê 0 durante 45 mil escritas destrói a confiança no painel inteiro.
FOLGA_METRICAS = (
    "SYSTEM_NORMALIZED_CPU_USER",
    "PROCESS_NORMALIZED_CPU_USER",
    "CONNECTIONS",
)


def _atlas_get(caminho: str, params: dict[str, Any] | None = None) -> Any:
    import requests
    from requests.auth import HTTPDigestAuth

    resp = requests.get(
        f"https://cloud.mongodb.com/api/atlas/v2/groups/{config.settings.atlas_project_id}{caminho}",
        auth=HTTPDigestAuth(config.settings.atlas_public_key, config.settings.atlas_private_key),
        headers={"Accept": "application/vnd.atlas.2025-03-12+json"},
        params=params,
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()


def _dp_ts(ponto: dict[str, Any]) -> datetime | None:
    bruto = ponto.get("timestamp")
    if not bruto:
        return None
    try:
        return datetime.fromisoformat(bruto.replace("Z", "+00:00"))
    except ValueError:
        return None


def _serie_resumo(medicao: dict[str, Any], desde: datetime | None = None) -> dict[str, Any] | None:
    """Máximo e último ponto de uma série, ignorando os buracos.

    A Admin API devolve `value: null` para minutos sem amostra, e um `max()`
    ingênuo estoura em TypeError no primeiro buraco — que aparece sempre no
    minuto corrente, ainda em formação.

    `desde` recorta a série na janela da execução. Sem esse recorte o painel
    resume dez minutos, e num run de 30 s o pico da carga fica diluído entre
    nove minutos de cluster parado: mediu-se ociosidade e chamou-se de folga.
    """
    pontos: list[tuple[datetime | None, float]] = []
    for ponto in medicao.get("dataPoints") or []:
        if ponto.get("value") is None:
            continue
        ts = _dp_ts(ponto)
        if desde is not None and (ts is None or ts < desde):
            continue
        pontos.append((ts, ponto["value"]))
    if not pontos:
        return None
    valores = [v for _, v in pontos]
    ultimo_ts = pontos[-1][0]
    return {
        "unidade": medicao.get("units"),
        "max": round(max(valores), 2),
        "ultimo": round(valores[-1], 2),
        "amostras": len(valores),
        "ate": ultimo_ts.isoformat() if ultimo_ts else None,
    }


def _folga_cluster_sync() -> dict[str, Any]:
    """
    Quanto do cluster a carga desta PoV realmente consumiu.

    O TPS entregue por esta demo é modesto e sozinho convida à leitura errada:
    "então o Atlas só aguenta isso". Sem o custo em CPU ao lado, o número não
    diz de quem é o teto — do gerador, da rede ou do cluster.

    Duas armadilhas, ambas encontradas medindo:

    1. As métricas de processo da Admin API são publicadas com um a dois
       minutos de atraso. Consultadas logo depois de uma execução de 30 s, elas
       ainda descrevem o cluster PARADO — e o painel concluía "ocioso" a partir
       de dados anteriores à carga. Por isso a série é recortada em
       `started_at` e, se nenhum ponto cobrir a execução, o veredito é
       `metricas_pendentes` em vez de um número.
    2. Resumir dez minutos dilui um run curto em nove minutos de ociosidade.
       O recorte na janela resolve os dois.

    O que se transfere para produção não é o TPS: é o par (TPS, %CPU) no tier
    declarado. Sizing de verdade exige medir no volume de verdade.
    """
    if not config.settings.atlas_configured:
        return {"estado": "nao_configurado",
                "motivo": "Admin API não configurada; a folga do cluster não pode ser medida."}

    agora = time.monotonic()
    if _folga_cache["dados"] and agora - _folga_cache["ts"] < 30:
        return _folga_cache["dados"]

    try:
        processos = _atlas_get("/processes").get("results") or []
        alvo = next(
            (p for p in processos
             if p.get("typeName") == "REPLICA_PRIMARY" and config.settings.atlas_cluster in (p.get("userAlias") or p.get("hostname") or "")),
            None,
        )
        # Um cluster com nome que não bate (alias diferente do informado no .env)
        # ainda tem um primário: preferir o primeiro a devolver "sem dados".
        if alvo is None:
            alvo = next((p for p in processos if p.get("typeName") == "REPLICA_PRIMARY"), None)
        if alvo is None:
            return {"estado": "indisponivel", "motivo": "Nenhum primário retornado pela Admin API."}

        medicoes = _atlas_get(
            f"/processes/{alvo['id']}/measurements",
            params=[("granularity", "PT1M"), ("period", "PT10M"), *[("m", m) for m in FOLGA_METRICAS]],
        )
    except Exception as exc:  # noqa: BLE001 - Admin API é opcional em toda a PoV
        return {"estado": "indisponivel", "motivo": f"{type(exc).__name__} ao consultar a Admin API."}

    # Janela da execução: sem execução conhecida não há recorte e o painel não
    # conclui nada. `started_at` sobrevive ao fim do run (só o /reset o limpa),
    # que é justamente quando as métricas atrasadas finalmente chegam.
    inicio_run = gerador.generator.started_at
    tps_pico = gerador.generator.tps_pico
    series = {}
    for medicao in medicoes.get("measurements") or []:
        resumo = _serie_resumo(medicao, desde=inicio_run)
        if resumo:
            series[medicao["name"]] = resumo

    # CPU normalizada do sistema é a leitura honesta (já dividida pelos núcleos);
    # a do processo entra só como reserva quando o tier não expõe a primeira.
    cpu = series.get("SYSTEM_NORMALIZED_CPU_USER") or series.get("PROCESS_NORMALIZED_CPU_USER")
    cpu_max = cpu["max"] if cpu else None

    entrega = _diagnostico_entrega(gerador.generator.measured_tps(), metricas.meter_write_ack.snapshot())
    limitador = entrega.get("limitador")
    tier = _cluster_info_sync().get("tier")

    # A Admin API publica em baldes de 1 minuto. Uma execução mais curta que
    # isso quase nunca cai inteira dentro de um balde: ela é somada com o
    # cluster parado do resto do minuto e a CPU sai diluída. Medido: o MESMO
    # perfil de carga leu 43% num run alinhado ao balde e 15% num run partido
    # entre dois. O número continua válido como PISO, e é assim que a tela o
    # apresenta — um run de 2 min ou mais elimina a ressalva.
    duracao = gerador.generator.duration_s
    subestimado = bool(duracao and duracao < 120)
    # Formatado isolado, e não com um replace na frase pronta: trocar "," por
    # "." no texto inteiro comia a pontuação das orações ("trabalho real. ainda
    # com folga."). O mesmo erro já estava documentado em routers/geo.py.
    pico_fmt = f"{tps_pico:,.0f}".replace(",", ".")

    if inicio_run is None or not tps_pico:
        veredito, detalhe = "sem_execucao", (
            "Nenhuma execução para atribuir. Uma leitura de CPU só significa alguma coisa ao "
            "lado do TPS que a produziu — rode o gerador e volte a esta tela."
        )
    elif cpu_max is None:
        veredito, detalhe = "metricas_pendentes", (
            "A execução terminou, mas o Atlas ainda não publicou as métricas do processo para "
            "essa janela — elas saem com um a dois minutos de atraso. A tela prefere dizer isto "
            "a concluir com o número anterior à carga."
        )
    elif cpu_max < CPU_COM_FOLGA_PCT:
        veredito = "cluster_com_folga"
        detalhe = (
            f"{pico_fmt} TPS entregues com o primário {tier or 'do tier atual'} em "
            f"{cpu_max:.1f}% de CPU. O teto desta execução "
            f"{'foi o ' + limitador.replace('_', ' ') if limitador else 'não foi o cluster'}"
            # Sob diluição, "sobra folga" é exatamente a conclusão que o número
            # não sustenta: parte do minuto é cluster parado.
            + ("." if subestimado else ": há folga de sobra no tier de entrada.")
        )
    elif cpu_max < CPU_TIER_EM_DISCUSSAO_PCT:
        veredito = "cluster_participando"
        detalhe = (
            f"{pico_fmt} TPS entregues com o primário {tier or 'do tier atual'} em "
            f"{cpu_max:.1f}% de CPU. Este é o número honesto para levar a uma conversa de "
            f"capacidade: o cluster está fazendo trabalho real, ainda com folga, e a alavanca "
            f"para o volume seguinte é o tier — com a conta visível, não estimada."
        )
    else:
        veredito = "cluster_no_limite"
        detalhe = (
            f"{pico_fmt} TPS levaram o primário {tier or 'do tier atual'} a {cpu_max:.1f}% "
            f"de CPU. Perto do teto do tier: daqui em diante o assunto é dimensionamento, e "
            f"nenhum número desta tela deve ser extrapolado."
        )

    if subestimado and cpu_max is not None:
        detalhe += (
            f" Leia como PISO: a execução durou {duracao}s e o Atlas publica em intervalos de "
            f"1 minuto, então o resto do minuto — com o cluster parado — entra na média. "
            f"Uma execução de 2 minutos ou mais dá o número cheio."
        )

    dados = {
        "estado": "ok",
        # Só o papel do nó, nunca o hostname: o host do Atlas carrega o nome do
        # cluster, e o nome do cluster costuma ser o nome do cliente. Este campo
        # vai para a tela e para os prints de um repositório público.
        "processo": "primário do replica set",
        "tier": tier,
        "cpu_subestimada": subestimado,
        "duracao_execucao_s": duracao,
        "janela": "execução atual" if inicio_run else "PT10M",
        "inicio_execucao": inicio_run.isoformat() if inicio_run else None,
        "series": series,
        "cpu_max_pct": cpu_max,
        "tps_pico": tps_pico,
        "limitador_entrega": limitador,
        "veredito": veredito,
        "detalhe": detalhe,
        "nota": (
            "Utilização do primário lida da Atlas Admin API, não estimada. Ela responde de quem "
            "é o teto nesta execução — não é sizing: um volume de produção precisa de medição no "
            "volume de produção."
        ),
    }
    _folga_cache.update(ts=agora, dados=dados)
    return dados


@router.get("/folga")
async def folga():
    return await asyncio.to_thread(_folga_cluster_sync)


def _medir_rtt(amostras: int = 5) -> dict[str, Any]:
    """
    RTT app ↔ cluster, medido com ping no admin.

    Sem isto a latência das colunas é lida como custo do change stream, quando
    boa parte é distância: apresentar do Brasil contra um cluster em us-east-1
    coloca ~1 RTT em cada salto. O número deixa a conta explícita.
    """
    medidas = []
    for _ in range(amostras):
        inicio = time.perf_counter()
        try:
            client.admin.command("ping")
        except PyMongoError:
            return {"rtt_ms": None, "erro": "cluster inacessível"}
        medidas.append((time.perf_counter() - inicio) * 1000)
    medidas.sort()
    return {"rtt_ms": round(medidas[len(medidas) // 2], 1), "amostras": len(medidas)}


@router.get("/rede")
async def rede():
    return await asyncio.to_thread(_medir_rtt)


async def preflight_checks() -> dict[str, dict[str, Any]]:
    """
    Checagens do módulo Streaming para o /preflight global.

    Sem isto, o comando que o apresentador roda para dizer "estou pronto"
    respondia ok sem olhar para nada do módulo 07 — processor parado, connector
    com task morta e índice TTL divergente passavam batido.

    `async def` de propósito: esta função faz I/O de rede síncrono (Atlas Admin
    API, Kafka Connect REST) por baixo, e cada chamada é envolvida aqui em
    `asyncio.to_thread` — mesmo padrão do resto do arquivo (ex. `_medir_rtt`
    acima). Isso remove a dependência implícita de o CHAMADOR também ser
    síncrono: antes, uma rota `async def` que chamasse isto direto travaria o
    event loop por até alguns segundos por connector.
    """
    checks: dict[str, dict[str, Any]] = {}

    try:
        indices = {i["name"]: i for i in await asyncio.to_thread(lambda: list(conexao.sdb[config.COL_TX].list_indexes()))}
        ttl = next((i for i in indices.values() if dict(i.get("key", {})) == {"ts": 1}), None)
        ttl_ok = bool(ttl) and ttl.get("expireAfterSeconds") == config.TTL_SECONDS
        unique_ok = "endToEndId_unique" in indices
        run_id_ok = "run_id_reconciliacao" in indices
        indices_ok = ttl_ok and unique_ok and run_id_ok
        faltantes = []
        if not ttl_ok:
            atual = ttl.get("expireAfterSeconds") if ttl else "ausente"
            faltantes.append(f"TTL esperado {config.TTL_SECONDS}s (atual: {atual})")
        if not unique_ok:
            faltantes.append("índice único endToEndId")
        if not run_id_ok:
            faltantes.append("índice run_id de reconciliação")
        checks["streaming_indices"] = {
            "ok": indices_ok,
            "message": (
                f"TTL {config.TTL_SECONDS}s + endToEndId único + run_id"
                if indices_ok
                else f"{'; '.join(faltantes)}; corrigidos no primeiro start do gerador"
            ),
        }
        docs = await asyncio.to_thread(conexao.sdb[config.COL_TX].estimated_document_count)
        checks["streaming_colecao"] = {
            "ok": docs < limpeza.DROP_ACIMA_DE,
            "message": f"{docs} documentos" + ("" if docs < limpeza.DROP_ACIMA_DE else " — rode o Reset antes da demo"),
        }
    except PyMongoError as exc:
        checks["streaming_colecao"] = {"ok": False, "message": f"inacessível: {type(exc).__name__}"}

    info = await asyncio.to_thread(_cluster_info_sync)
    auto = info.get("autoscaling") or {}
    if auto.get("ativo"):
        checks["cluster_tier"] = {
            "ok": True,
            "message": f"cluster em {info['tier']} — dentro do auto-scaling "
                       f"{auto.get('min')}→{auto.get('max')}",
        }
    else:
        checks["cluster_tier"] = {"ok": True, "message": f"cluster em {info['tier']}"}

    # ASP e Kafka são o equipamento de GRAVAÇÃO, não o de demonstração: a aba 07
    # reproduz uma execução já medida contra eles. Fora do modo ao vivo, estarem
    # desligados é o estado correto — reportá-los em vermelho faria o pré-voo
    # parecer quebrado justamente quando está como deveria.
    if not config.AO_VIVO:
        checks["streaming_asp"] = {
            "ok": True,
            "message": "não provisionado — a aba 07 reproduz uma execução gravada",
        }
        checks["streaming_kafka"] = {
            "ok": True,
            "message": "não provisionado — a aba 07 reproduz uma execução gravada",
        }
        return checks

    ok_asp, detalhe_asp, tier = await asyncio.to_thread(asp._asp_reachable)
    atraso = await asyncio.to_thread(asp._asp_atraso_s) if ok_asp else None
    if atraso is not None and atraso > asp.ASP_ATRASO_ALERTA_S:
        ok_asp, detalhe_asp = False, f"processor {tier} drenando backlog ({atraso:.0f}s) — rode o Reset"
    if tier and tier not in detalhe_asp:
        detalhe_asp = f"{detalhe_asp} ({tier})"
    checks["streaming_asp"] = {"ok": ok_asp, "message": detalhe_asp}

    try:
        connector = await asyncio.to_thread(kafka._connector_status_sync)
        checks["streaming_kafka"] = {
            "ok": connector["estado"] == "RUNNING",
            "message": f"{connector['estado']} — {connector['detalhe']}",
        }
    except Exception as exc:  # noqa: BLE001 - Kafka é opcional
        checks["streaming_kafka"] = {"ok": False, "message": f"Connect indisponível ({type(exc).__name__})"}

    return checks


@router.get("/cenario")
async def cenario():
    """Marcos comparaveis com o PIX, sem converter a PoV em benchmark."""
    return {
        "premissas": {
            "workload": "sintético",
            "objetivo": "provar integridade, recuperação, fan-out, janela, estado e DLQ",
            "sizing": False,
        },
        "presets": ([
            {"label": "Operação típica", "tps": min(config.TPS_MAX, config.PIX_FATIA_PICO_TPS), "modo": "individual",
             "detalhe": "uma transação por insert · latência real de um PIX individual"},
            {"label": "Pico sustentado", "tps": min(config.TPS_MAX, config.PIX_FATIA_PICO_TPS * 2),
             "modo": "individual",
             "detalhe": "dobro da operação típica com o caminho pós-commit abaixo de 35 ms"},
            # 12k só existe em modo lote, e com o gargalo dito em voz alta: no
            # modo individual o teto é o cliente Python, não o Atlas. Oferecer
            # 12k individual convidava a demo a quebrar no palco.
            {"label": "Volume em lote", "tps": min(config.TPS_MAX, 12_000), "modo": "lote",
             "detalhe": "micro-batches; história de volume, não de latência por transação"},
        ] if config.MODO_ESCRITA_PADRAO == "individual" else [
            {"label": "Escala de referência", "tps": min(config.TPS_MAX, config.PIX_FATIA_PICO_TPS),
             "detalhe": "fatia configurável do pico sustentado planejado pelo BCB"},
            {"label": "Confortável medido", "tps": min(config.TPS_MAX, 4_000),
             "detalhe": "abaixo do ponto em que um cursor único acumulou lag"},
            {"label": "Recomendado para a PoV", "tps": min(config.TPS_MAX, 8_000),
             "detalhe": "carga ponta a ponta medida com latência controlada"},
            {"label": "Stress — escala Brasil", "tps": min(config.TPS_MAX, config.PIX_BRASIL_PICO_TPS),
             "detalhe": "10 mil TPS testa headroom; pode abrir backlog pós-commit"},
        ]),
        "default_tps": config.DEMO_TPS_INDIVIDUAL if config.MODO_ESCRITA_PADRAO == "individual" else config.DEMO_TPS_DEFAULT,
        "default_duration_s": config.DEMO_DURATION_DEFAULT_S,
        "modo_escrita": config.MODO_ESCRITA_PADRAO,
        "teto_individual_tps": config.DEMO_TPS_INDIVIDUAL,
        "referencia_pix": {
            "premissa_participacao_pct": round(config.PIX_PARTICIPACAO * 100, 1),
            "recorde_brasil_transacoes_dia": config.PIX_RECORDE_DIA,
            "recorde_brasil_data": config.PIX_RECORDE_DATA,
            "media_brasil_tps": config.PIX_BRASIL_MEDIA_TPS,
            "media_fatia_tps": config.PIX_FATIA_MEDIA_TPS,
            "pico_sustentado_brasil_tps": config.PIX_BRASIL_PICO_TPS,
            "pico_sustentado_fatia_tps": config.PIX_FATIA_PICO_TPS,
            "fontes": [config.PIX_FONTE_RECORDE, config.PIX_FONTE_PICO],
            "nota": (
                "Numeros publicos do BCB. A fatia e uma premissa de apresentacao "
                "(PIX_PARTICIPACAO_PCT), nao distribuicao intradia real nem "
                "capacidade certificada do Atlas."
            ),
        },
        "tps_max": config.TPS_MAX,
        "ambiente": {
            "cluster": (await asyncio.to_thread(_cluster_info_sync))["tier"],
            "particoes_consumo": config.CS_PARTICOES,
            "nota": "Os números mostram apenas esta execução. Não são capacidade do produto nem sizing.",
        },
    }
