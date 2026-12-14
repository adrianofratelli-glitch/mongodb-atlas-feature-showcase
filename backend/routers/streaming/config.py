"""Configuração do streaming lida do ambiente (constantes; sem I/O)."""

from __future__ import annotations

import os

from settings import settings  # noqa: F401 (dono de streaming.settings: os demais submódulos leem config.settings)

STREAM_DB = os.getenv("STREAMING_DB", "pix").strip() or "pix"
COL_TX = "transacoes"
COL_WINDOWS = "metricas_janela"
COL_DLQ = "dlq"
COL_DLQ_AUDIT = "dlq_audit"
COL_CHECKPOINTS = "consumer_checkpoints"
TOPIC = f"atlas.{STREAM_DB}.{COL_TX}"
CONNECTOR_NAME = os.getenv("CONNECT_CONNECTOR_NAME", "atlas-pix-source").strip() or "atlas-pix-source"
CONNECT_URL = os.getenv("CONNECT_URL", "http://localhost:8083").strip()
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:19092").strip()
KAFKA_CONSUMER_GROUP = (
    os.getenv("KAFKA_CONSUMER_GROUP", "showcase-pix-observer").strip()
    or "showcase-pix-observer"
)
# Modo ao vivo = ambiente de GRAVAÇÃO (ASP + Kafka provisionados). Fora dele, a
# aba 07 reproduz uma execução já gravada e esses serviços ficam desligados de
# propósito — ver `scripts/ambiente.sh` e `bin/overview --ao-vivo`.
AO_VIVO = os.getenv("STREAMING_AO_VIVO", "0").strip().lower() in {"1", "true", "yes"}
ASP_ENABLED = os.getenv("ASP_ENABLED", "false").strip().lower() in {"1", "true", "yes"}
ASP_CONNECTION_STRING = os.getenv("ASP_CONNECTION_STRING", "").strip()
ASP_PROCESSOR_NAME = os.getenv("ASP_PROCESSOR_NAME", "pixJanelas5s").strip() or "pixJanelas5s"
ASP_CONNECTION_NAME = os.getenv("ASP_CONNECTION_NAME", "atlasCluster").strip() or "atlasCluster"
# Segundo processor: o sinal de risco geográfico em event time. Existe separado
# porque um pipeline implantado tem um único sink terminal — este termina em
# geo.sinais_ao_vivo, o outro em pix.metricas_janela.
ASP_GEO_PROCESSOR_NAME = (
    os.getenv("ASP_GEO_PROCESSOR_NAME", "geoSinais30s").strip() or "geoSinais30s"
)
# Só para exibição: o que está provisionado nesta PoV.
CLUSTER_TIER = os.getenv("CLUSTER_TIER", "M20").strip() or "M20"
# O teto permite calibrar acima do pico Brasil sem transformar o gerador em uma
# ferramenta de carga irrestrita. O default de palco e 8 mil TPS; isso nao
# promete permanencia em M20: a
# execucao mostra o tier real e pode escalar a M30 se a telemetria exigir.
# Capacidade e sizing continuam dependendo de teste representativo, working set,
# indices, duracao, latencia de rede e SLOs do cliente.
TPS_MAX = 15_000
# Teto de uma escrita do gerador (CSOT do driver assíncrono). Sem ele, um socket
# travado deixava a escrita em voo para sempre e o Parar/o /reset esperavam junto.
ESCRITA_TIMEOUT_MS = max(1_000, int(os.getenv("STREAMING_ESCRITA_TIMEOUT_MS", "15000")))
# O Parar espera as escritas em voo por no máximo isto; o que sobrar é contado e logado.
STOP_ESPERA_S = ESCRITA_TIMEOUT_MS / 1000 + 5
CONCEPT_TPS = min(TPS_MAX, max(10, int(os.getenv("STREAMING_CONCEPT_TPS", "200"))))
# Modo de escrita da demo. "individual" é o padrão porque é o que corresponde a
# um PIX real: uma transação, um insert. Ele só se tornou viável com o cluster
# na mesma região do gerador.
MODO_ESCRITA_PADRAO = os.getenv("STREAMING_MODO_ESCRITA", "individual").strip() or "individual"
if MODO_ESCRITA_PADRAO not in ("individual", "lote"):
    MODO_ESCRITA_PADRAO = "individual"
DEMO_TPS_DEFAULT = min(TPS_MAX, max(1, int(os.getenv("STREAMING_DEMO_TPS", "8000"))))
# Alvo do modo individual: 2.000 TPS.
#
# Curva medida em sa-east-1 com os três consumidores ativos (alvo → medido,
# Kafka p50, que é sempre o primeiro a degradar):
#
#   1.000 → 1.018,  28 ms      2.500 → 2.277,  100 ms
#   2.000 → 2.095,  35 ms      3.000 → 2.544,  263 ms
#                              4.000 → 3.015, 1.003 ms
#
# 2.000 é o último patamar que ENTREGA o alvo e mantém todo o caminho
# pós-commit abaixo de 35 ms. Acima disso o consumidor Kafka local vira o
# gargalo — não o Atlas, que segue ingerindo cada PIX em 3 ms.
DEMO_TPS_INDIVIDUAL = min(TPS_MAX, max(1, int(os.getenv("STREAMING_DEMO_TPS_INDIVIDUAL", "2000"))))
DEMO_DURATION_DEFAULT_S = min(120, max(10, int(os.getenv("STREAMING_DEMO_DURATION_S", "30"))))

# Referencia de escala do PIX no Brasil, a partir de numeros PUBLICOS do BCB.
# Nao e sizing e nao pressupoe nenhuma instituicao especifica: cada plateia
# calcula a propria participacao a partir daqui.
# - recorde de 313.339.828 PIX em 05/12/2025 -> 3.627 TPS medios no dia;
# - planejamento do BCB para 10 mil TPS de pico sustentado.
#
# A fatia usada nos presets e configuravel (`PIX_PARTICIPACAO_PCT`) justamente
# para a PoV servir a qualquer instituicao: 10% e so o valor de partida.
PIX_RECORDE_DIA = 313_339_828
PIX_RECORDE_DATA = "2025-12-05"
PIX_BRASIL_MEDIA_TPS = round(PIX_RECORDE_DIA / 86_400)
PIX_BRASIL_PICO_TPS = 10_000
PIX_PARTICIPACAO = min(1.0, max(0.01, float(os.getenv("PIX_PARTICIPACAO_PCT", "10")) / 100))
PIX_FATIA_MEDIA_TPS = round(PIX_BRASIL_MEDIA_TPS * PIX_PARTICIPACAO)
PIX_FATIA_PICO_TPS = round(PIX_BRASIL_PICO_TPS * PIX_PARTICIPACAO)
PIX_FONTE_RECORDE = "https://www.bcb.gov.br/estabilidadefinanceira/estatisticaspix"
PIX_FONTE_PICO = "https://www.bcb.gov.br/Adm/Edital/pregaoe/DEMAP901082024/arq01_DEMAP901082024.pdf"

# TTL = rede de segurança, não a limpeza principal (essa é o botão Reset, que
# dropa a coleção na hora).
#
# Em regime o deletor do TTL remove na mesma taxa em que se insere, qualquer que
# seja a janela; o que a janela decide é o TAMANHO do conjunto vivo. A 1800 s a
# coleção estabilizava perto de um milhão de documentos — dados e índices
# maiores que o cache do WiredTiger de um M20, o que sozinho sustentava a
# pressão de memória que dispara o auto-scaling.
#
# A 300 s o TTL continua maior que a rodada e sua drenagem. Ele é apenas uma
# rede de segurança: em 8 mil TPS o Reset imediato é obrigatório entre ensaios
# para o conjunto vivo não crescer até milhões de documentos.
TTL_SECONDS = int(os.getenv("STREAMING_TTL_SEGUNDOS", "300"))
# Partições do consumo do change stream (um cursor + uma thread por partição).
CS_PARTICOES = max(1, int(os.getenv("STREAMING_CS_PARTICOES", "4")))
# Checkpoint persistido mais velho que isto é descartado ao subir o worker.
# Medido em 2026-11-13: retomar de um token de ~18 h fazia o servidor varrer o
# oplog inteiro do intervalo; cada getMore passava do socketTimeout (16 s) e o
# worker ficava em "retomando do checkpoint" para sempre, com zero eventos.
CS_CHECKPOINT_MAX_S = max(0, int(os.getenv("STREAMING_CS_CHECKPOINT_MAX_S", "600")))
# Amostragem do feed SSE (contadores e percentis seguem cobrindo 100%).
FEED_INTERVALO_S = 0.12
METRICAS_INTERVALO_S = 0.5
# Janela de 5 s + 2 s de allowed lateness. Depois que o gerador para, um evento
# tecnico posterior avanca o watermark e fecha a ultima janela da execucao.
ASP_WATERMARK_FLUSH_S = 7.2
ASP_WATERMARK_RUN_ID = "__demo_watermark__"
