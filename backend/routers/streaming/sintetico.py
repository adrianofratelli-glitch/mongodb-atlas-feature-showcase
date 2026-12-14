"""Geração de dados sintéticos (PIX, cartão, municípios, terminais)."""

from __future__ import annotations

import json
import os
import math
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from bson import Decimal128

from . import comum, config

# Distribuição sintética de UFs para produzir grupos diferentes nas janelas.
_UFS = ["SP", "RJ", "MG", "RS", "PR", "BA", "PE", "SC", "GO", "CE"]
_UF_PESOS = [30, 14, 11, 8, 8, 7, 6, 6, 5, 5]

# ---------------------------------------------------------------------------
# Canal de cartão presencial — a metade georreferenciada do mesmo stream.
#
# PIX não carrega coordenada, e essa afirmação continua valendo. O que muda é o
# escopo do stream: ele deixa de ser "PIX" e passa a ser "eventos de pagamento
# da plataforma", com dois canais. PIX segue sem ponto; compra presencial com
# cartão carrega a coordenada CADASTRAL do terminal do adquirente — a mesma
# modelagem do módulo 08, lendo a mesma tabela de municípios.
#
# É isso que permite ao ASP calcular risco geográfico EM EVENT TIME, na
# passagem, em vez de o módulo 08 varrer histórico sob demanda.
# ---------------------------------------------------------------------------
CARTAO_PCT = min(90, max(0, int(os.getenv("STREAMING_CARTAO_PCT", "18"))))
GEO_DB_NOME = os.getenv("GEO_DB", "geo").strip() or "geo"
COL_SINAIS = "sinais_ao_vivo"
# Velocidade acima da qual o par vira sinal. 900 km/h ~ jato comercial: é o
# limiar didático do módulo 08, mantido igual para as duas telas concordarem.
SINAL_LIMITE_KMH = float(os.getenv("STREAMING_SINAL_KMH", "900"))

_MUNICIPIOS: list[dict[str, Any]] = json.loads(
    (Path(__file__).resolve().parents[2] / "data" / "municipios.json").read_text(encoding="utf-8")
)["municipios"]
_MUN_PESOS = [m["peso"] for m in _MUNICIPIOS]
_CATEGORIAS_CARTAO = ["alimentação", "combustível", "farmácia", "vestuário", "serviços"]
_TIPOS_CARTAO = ["CARTAO_DEBITO"] * 6 + ["CARTAO_CREDITO"] * 4
# Duas populações de portadores, e a separação é deliberada.
#
# O tráfego comum precisa ser dilúido: com poucos cartões, cada um compraria
# dezenas de vezes por janela e qualquer viagem legítima viraria alerta — a
# 2.000 TPS isso dava 0,4% das compras sinalizadas, taxa que não existe em
# operação real.
#
# Os pares plantados usam uma faixa PRÓPRIA de cartões, que o tráfego comum
# nunca toca. Sem isso, as duas compras do par eram diluídas entre as outras
# compras do mesmo cartão na janela, os extremos deixavam de ser os dois pontos
# plantados, e o sinal garantido da demo se classificava como emergente —
# destruindo justamente a distinção que a tela usa como evidência.
CARTAO_CLIENTES = 12_000
CARTAO_CLIENTES_PLANTADOS = 400


def _catalogo_terminais() -> dict[tuple[int, str], list[dict[str, Any]]]:
    """
    Terminais estáveis: mesma ideia (e mesmo formato de id) do seed do módulo 08.

    Gerado uma vez, com semente fixa, para que o terminal `POS0301` esteja
    sempre no mesmo ponto — um terminal que muda de lugar a cada compra
    inviabilizaria qualquer conversa sobre proveniência.
    """
    rng = random.Random(20260807)
    catalogo: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for cidade, mun in enumerate(_MUNICIPIOS):
        for indice, categoria in enumerate(_CATEGORIAS_CARTAO):
            catalogo[(cidade, categoria)] = [
                {
                    "id": f"POS{cidade:02d}{indice:02d}{numero:02d}",
                    "coordinates": [
                        round(mun["lng"] + rng.gauss(0, 4.0) / (111.32 * max(0.2, math.cos(math.radians(mun["lat"])))), 6),
                        round(mun["lat"] + rng.gauss(0, 4.0) / 111.32, 6),
                    ],
                }
                for numero in range(8)
            ]
    return catalogo


_TERMINAIS = _catalogo_terminais()
# Cidade "de casa" de cada portador: sem isso todo cartão viajaria o tempo todo
# e o sinal perderia qualquer significado.
_CASA_CLIENTE = [
    random.Random(20260807 + i).choices(range(len(_MUNICIPIOS)), weights=_MUN_PESOS, k=1)[0]
    for i in range(CARTAO_CLIENTES + CARTAO_CLIENTES_PLANTADOS)
]


def _municipio_distante(origem: int, minimo_km: float = 700.0) -> int:
    """Índice de um município a pelo menos `minimo_km` — mesma regra do módulo 08.

    Sorteia entre TODOS os candidatos válidos: devolver sempre o primeiro fazia
    quase todo par plantado terminar na mesma cidade, e a coluna de trajeto da
    tela virava uma lista repetida.
    """
    base = _MUNICIPIOS[origem]
    candidatos = [
        i for i, m in enumerate(_MUNICIPIOS)
        if i != origem and _haversine_km(base["lat"], base["lng"], m["lat"], m["lng"]) >= minimo_km
    ]
    return random.choice(candidatos) if candidatos else (origem + 1) % len(_MUNICIPIOS)


def _haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lng2 - lng1) / 2) ** 2)
    return 2 * 6371.0088 * math.asin(min(1.0, math.sqrt(a)))

# ---------------------------------------------------------------------------
# Perfil de valores — PREMISSA declarada, exposta em /streaming/cenario.
#
# Um sorteio uniforme entre R$ 5 e R$ 9.500 dá ticket médio de ~R$ 4.750, o que
# não se parece com PIX nenhum: o fluxo real é MUITO assimétrico — muita
# transferência pequena do dia a dia e uma cauda longa de valores altos, que
# concentra a maior parte do dinheiro em poucas transações.
#
# Cada tipo tem seu peso na CONTAGEM de transações e suas faixas de valor com
# pesos próprios. Assim a mediana fica baixa, a média fica bem acima da
# mediana, e o volume financeiro se concentra na cauda — as três propriedades
# que uma squad de pagamentos espera ver.
# ---------------------------------------------------------------------------
# Duas calibrações, trocáveis por STREAMING_PERFIL_VALORES:
#
#   varejo (default) — mediana ~R$ 90, média ~R$ 570. Muita transferência
#     pequena do dia a dia; é o formato clássico do PIX P2P.
#   corpo_medio      — mediana ~R$ 490, com ~73% das transações entre R$ 100 e
#     R$ 2.000. Para quando o mix do cliente é mais de pagamento a lojista.
#
# As duas mantêm a cauda longa DE PROPÓSITO: sem ela, média e mediana ficam
# quase iguais (num sorteio uniforme de R$ 100 a 2.000, a razão cai para 1,4×
# e o 1% maior carrega só 3% do volume), e some justamente a assimetria que
# faz uma squad de pagamentos reconhecer o próprio fluxo.
PERFIS_VALORES: dict[str, dict[str, Any]] = {
    "varejo": {
        "tipos": [("PIX", 100)],
        "faixas": {
            "PIX": [
                (46, 5.0, 60.0), (33, 60.0, 250.0), (17, 250.0, 1_200.0),
                (3.7, 1_200.0, 6_000.0), (0.3, 6_000.0, 30_000.0),
            ],
        },
    },
    "corpo_medio": {
        "tipos": [("PIX", 100)],
        "faixas": {
            "PIX": [
                (15, 20.0, 100.0), (45, 100.0, 700.0), (30, 700.0, 2_000.0),
                (9, 2_000.0, 8_000.0), (1, 8_000.0, 25_000.0),
            ],
        },
    },
}
PERFIL_ATIVO = os.getenv("STREAMING_PERFIL_VALORES", "varejo").strip() or "varejo"
if PERFIL_ATIVO not in PERFIS_VALORES:
    PERFIL_ATIVO = "varejo"
PERFIL_TIPOS: list[tuple[str, int]] = PERFIS_VALORES[PERFIL_ATIVO]["tipos"]
PERFIL_VALORES: dict[str, list[tuple[float, float, float]]] = PERFIS_VALORES[PERFIL_ATIVO]["faixas"]
_TIPOS = [t for t, _ in PERFIL_TIPOS]
_TIPO_PESOS = [p for _, p in PERFIL_TIPOS]


def _sorteia_valor(tipo: str) -> float:
    faixas = PERFIL_VALORES[tipo]
    peso, minimo, maximo = random.choices(faixas, weights=[f[0] for f in faixas])[0]
    # Uniforme em escala LOG dentro da faixa: sem isso, cada faixa teria média
    # no seu ponto médio e a distribuição ficaria com degraus artificiais.
    return round(math.exp(random.uniform(math.log(minimo), math.log(maximo))), 2)


def _ponto_cartao(cliente: int, cidade: int, quando: datetime,
                  run_id: str, sequencia: int | None,
                  origem_sinal: str | None = None) -> dict[str, Any]:
    """Uma compra presencial: coordenada do terminal, com proveniência junto."""
    mun = _MUNICIPIOS[cidade]
    categoria = random.choice(_CATEGORIAS_CARTAO)
    terminal = random.choice(_TERMINAIS[(cidade, categoria)])
    tipo = random.choice(_TIPOS_CARTAO)
    doc = {
        "endToEndId": f"C{uuid.uuid4().hex[:31].upper()}",
        "run_id": run_id,
        "sequencia": sequencia,
        "canal": "CARTAO_PRESENCIAL",
        "clienteId": f"CLI{cliente:05d}",
        "particao": cliente % config.CS_PARTICOES,
        "valor": Decimal128(f"{_sorteia_valor('PIX'):.2f}"),
        "tipo": tipo,
        "uf": mun["uf"],
        "municipio": mun["municipio"],
        "estabelecimento": {"categoria": categoria},
        "local": {"type": "Point", "coordinates": terminal["coordinates"]},
        "dispositivo": {"id": terminal["id"], "canal": "POS_PRESENCIAL"},
        "localizacaoMeta": {"origem": "TERMINAL_ADQUIRENTE", "qualidade": "CADASTRAL"},
        # Dois instantes distintos, e a distinção não é cosmética:
        #
        #   ts          — quando o evento entrou no stream. É o campo do TTL e o
        #                 que ordena o fluxo.
        #   compradaEm  — quando a compra aconteceu no terminal, que pode ser
        #                 minutos antes: a captura do adquirente atrasa.
        #
        # A velocidade do sinal de risco se calcula sobre `compradaEm`. Colocar
        # esse instante retroativo em `ts` fazia o TTL apagar a compra mais
        # antiga do par antes da reconciliação — a fonte contava menos que os
        # três consumidores, e a diferença parecia perda quando era expiração.
        "ts": comum._now(),
        "compradaEm": quando,
        "status": "liquidada",
    }
    if origem_sinal:
        # Rastro honesto: a tela separa o par que o gerador armou do par que
        # emergiu do tráfego. Sem isso, "detectamos 5" é indistinguível de
        # "plantamos 5".
        doc["origemSinal"] = origem_sinal
    return doc


def _par_impossivel(run_id: str, sequencia: int | None) -> list[dict[str, Any]]:
    """
    Duas compras do mesmo cartão, distantes demais para o tempo entre elas.

    As duas chegam juntas ao stream — é a captura que chega junta, não a compra.
    O intervalo real entre as compras (`ts`) fica em minutos, então a velocidade
    resultante é da ordem de milhares de km/h, e não de um número absurdo que
    só existiria por causa do tamanho da janela.
    """
    # Faixa exclusiva dos pares: nenhum destes cartões aparece no tráfego comum.
    cliente = CARTAO_CLIENTES + random.randrange(CARTAO_CLIENTES_PLANTADOS)
    origem = _CASA_CLIENTE[cliente]
    destino = _municipio_distante(origem)
    agora = comum._now()
    # O intervalo sai da velocidade desejada, não o contrário. Sorteando minutos
    # direto, a velocidade implícita ficava na casa das dezenas de milhares de
    # km/h — ordens de grandeza além de qualquer padrão real de cartão clonado.
    # Entre 1.100 e 9.000 km/h os casos nascem na faixa em que fraude acontece,
    # incluindo os limítrofes logo acima do limiar configurado.
    origem_mun, destino_mun = _MUNICIPIOS[origem], _MUNICIPIOS[destino]
    km_par = _haversine_km(
        origem_mun["lat"], origem_mun["lng"], destino_mun["lat"], destino_mun["lng"],
    )
    minutos = (km_par / random.uniform(1_100.0, 9_000.0)) * 60
    return [
        _ponto_cartao(cliente, origem, agora - timedelta(minutes=minutos), run_id, sequencia, "plantado"),
        _ponto_cartao(cliente, destino, agora, run_id, sequencia, "plantado"),
    ]


def _new_cartao(run_id: str = "execucao-local", sequencia: int | None = None) -> dict[str, Any]:
    """Compra presencial de rotina: o portador compra perto de casa."""
    cliente = random.randrange(CARTAO_CLIENTES)
    cidade = _CASA_CLIENTE[cliente]
    if random.random() < 0.0006:
        # Viagem legítima, e rara. Em 6% o portador teleportava a cada poucos
        # segundos e a tela virava uma parede de alertas — mais falso positivo
        # do que qualquer detector produziria com dado real. Nesta ordem de
        # grandeza, um par distante do mesmo cartão na mesma janela é
        # coincidência do tráfego: quando aparece, o sinal foi EMERGENTE,
        # achado pelo pipeline e não montado pelo gerador.
        cidade = random.choices(range(len(_MUNICIPIOS)), weights=_MUN_PESOS, k=1)[0]
    # Atraso de captura do adquirente: a compra aconteceu até 10 min antes de o
    # evento chegar. É o que dá escala de minutos ao intervalo entre duas
    # compras do mesmo cartão — sem isso toda velocidade sai na casa das
    # dezenas de milhares de km/h só porque os eventos chegaram juntos.
    atraso = timedelta(seconds=random.uniform(0, 600))
    return _ponto_cartao(cliente, cidade, comum._now() - atraso, run_id, sequencia)


def _new_transacao(run_id: str = "execucao-local", sequencia: int | None = None) -> dict[str, Any]:
    if CARTAO_PCT and random.randrange(100) < CARTAO_PCT:
        return _new_cartao(run_id, sequencia)
    pagador = random.randint(1, 5000)
    tipo = random.choices(_TIPOS, weights=_TIPO_PESOS)[0]
    return {
        "canal": "PIX",
        "endToEndId": f"E{uuid.uuid4().hex[:31].upper()}",
        "run_id": run_id,
        "sequencia": sequencia,
        "pagadorId": f"P{pagador:06d}",
        # Partição de consumo derivada do pagador — é assim que um banco
        # particionaria o fluxo (por conta), e é o que permite um consumidor
        # por partição em vez de um cursor único para tudo.
        "particao": pagador % config.CS_PARTICOES,
        "recebedorId": f"R{random.randint(1, 800):06d}",
        "valor": Decimal128(f"{_sorteia_valor(tipo):.2f}"),
        "tipo": tipo,
        "uf": random.choices(_UFS, weights=_UF_PESOS)[0],
        "ts": comum._now(),
        "status": "liquidada",
    }
