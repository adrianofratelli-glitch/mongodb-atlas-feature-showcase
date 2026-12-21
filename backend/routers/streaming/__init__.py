"""
Router: Streaming — as três formas de reagir a mudanças no Atlas, lado a lado.

Um único gerador de escritas (pix.transacoes) alimenta as três colunas:

  1. Change Streams          — collection.watch() dentro do próprio backend.
  2. MongoDB Kafka Connector — source connector publica em atlas.pix.transacoes;
                               o backend consome o tópico.
  3. Atlas Stream Processing — processor gerenciado agrega em janelas de 10s e
                               faz $merge em pix.metricas_janela; o backend lê o
                               resultado por change stream (fecho didático: o
                               resultado do ASP volta pela coluna 1).

REGRA: o workload é sintético, mas todos os caminhos e resultados são reais.
O objetivo é provar integridade, recuperação e capacidades com carga moderada,
não produzir um benchmark ou sizing de produção.
"""

from __future__ import annotations

import sys
import types

from fastapi import APIRouter

from . import (  # noqa: F401 (carrega todos; _DONO resolve por nome)
    config, conexao, sintetico, comum, metricas, digest, rastreio, gerador, diagnostico, limpeza, changestream,
    kafka, atlas_admin, falhas, asp, conferencia,
)

router = APIRouter(prefix="/streaming", tags=["Streaming"])
router.include_router(gerador.router)
router.include_router(diagnostico.router)
router.include_router(limpeza.router)
router.include_router(changestream.router)
router.include_router(kafka.router)
router.include_router(falhas.router)
router.include_router(asp.router)
router.include_router(conferencia.router)

# Nome de topo -> submódulo dono. Leitura de `streaming.X` resolve no dono (sempre o valor atual);
# troca (monkeypatch) tem de ser feita no dono, senão não vale para quem chama.
_DONO = {
    **dict.fromkeys((
        "AO_VIVO", "ASP_CONNECTION_NAME", "ASP_CONNECTION_STRING", "ASP_ENABLED", "ASP_GEO_PROCESSOR_NAME",
        "ASP_PROCESSOR_NAME", "ASP_WATERMARK_FLUSH_S", "ASP_WATERMARK_RUN_ID", "CLUSTER_TIER",
        "COL_CHECKPOINTS", "COL_DLQ", "COL_DLQ_AUDIT", "COL_TX", "COL_WINDOWS", "CONCEPT_TPS",
        "CONNECTOR_NAME", "CONNECT_URL", "CS_CHECKPOINT_MAX_S", "CS_PARTICOES", "DEMO_DURATION_DEFAULT_S",
        "DEMO_TPS_DEFAULT", "DEMO_TPS_INDIVIDUAL", "ESCRITA_TIMEOUT_MS", "FEED_INTERVALO_S",
        "KAFKA_BROKERS", "KAFKA_CONSUMER_GROUP", "METRICAS_INTERVALO_S", "MODO_ESCRITA_PADRAO",
        "PIX_BRASIL_MEDIA_TPS", "PIX_BRASIL_PICO_TPS", "PIX_FATIA_MEDIA_TPS", "PIX_FATIA_PICO_TPS",
        "PIX_FONTE_PICO", "PIX_FONTE_RECORDE", "PIX_PARTICIPACAO", "PIX_RECORDE_DATA", "PIX_RECORDE_DIA",
        "STOP_ESPERA_S", "STREAM_DB", "TOPIC", "TPS_MAX", "TTL_SECONDS", "settings",
    ), "config"),
    **dict.fromkeys((
        "TTL_INDEX_NAME", "_acliente", "_ensure_indexes", "acol_tx", "fechar_cliente_async", "sdb",
    ), "conexao"),
    **dict.fromkeys((
        "CARTAO_CLIENTES", "CARTAO_CLIENTES_PLANTADOS", "CARTAO_PCT", "COL_SINAIS", "GEO_DB_NOME",
        "PERFIL_ATIVO", "PERFIL_TIPOS", "PERFIL_VALORES", "PERFIS_VALORES", "SINAL_LIMITE_KMH",
        "_CASA_CLIENTE", "_CATEGORIAS_CARTAO", "_MUNICIPIOS", "_MUN_PESOS", "_TERMINAIS", "_TIPOS",
        "_TIPOS_CARTAO", "_TIPO_PESOS", "_UFS", "_UF_PESOS", "_catalogo_terminais", "_haversine_km",
        "_municipio_distante", "_new_cartao", "_new_transacao", "_par_impossivel", "_ponto_cartao",
        "_sorteia_valor",
    ), "sintetico"),
    **dict.fromkeys((
        "_idade_checkpoint_s", "_now", "_sse", "_sse_response", "_sse_stream",
    ), "comum"),
    **dict.fromkeys((
        "Hub", "IngestaoServidor", "Meter", "_oplatencies_writes", "_percentis_do_histograma", "hub_asp",
        "hub_cs", "hub_kafka", "ingestao_servidor", "meter_asp", "meter_cs", "meter_kafka", "meter_leitura",
        "meter_write_ack",
    ), "metricas"),
    **dict.fromkeys((
        "_EXT_NUM", "_canonico", "_digest_de", "_ms_de_data", "_num_canonico", "_valor_json", "centavos_de",
        "digest_agregado", "digest_documento", "_PREFIXO_NAO_TEXTUAL", "chave_e2e",
    ), "digest"),
    **dict.fromkeys((
        "RunTracker", "run_tracker",
    ), "rastreio"),
    **dict.fromkeys((
        "Generator", "GeneratorStart", "generator", "generator_start", "generator_status", "generator_stop",
    ), "gerador"),
    **dict.fromkeys((
        "ACK_DOMINADO_POR_REDE_MS", "CPU_COM_FOLGA_PCT", "CPU_TIER_EM_DISCUSSAO_PCT", "ENTREGA_OK",
        "FOLGA_METRICAS", "SondaLeitura", "_atlas_get", "_cluster_cache", "_cluster_info_sync",
        "_diagnostico_entrega", "_dp_ts", "_folga_cache", "_folga_cluster_sync", "_medir_rtt",
        "_oplog_cache", "_oplog_janela", "_perfil_medido", "_serie_resumo", "cenario", "cluster", "folga",
        "leitura", "oplog", "perfil_valores", "preflight_checks", "rede", "sonda_leitura",
    ), "diagnostico"),
    **dict.fromkeys((
        "DROP_ACIMA_DE", "_asp_command", "_asp_stop_wait", "_drop_and_recreate", "_purge", "_reset",
        "_reset_lock", "_resto_exato", "reset",
    ), "limpeza"),
    **dict.fromkeys((
        "CHANGE_STREAM_HISTORY_LOST_CODES", "ChangeStreamCluster", "ChangeStreamWorker",
        "_resume_token_invalido", "changestream_drop_resume", "changestream_sse", "changestream_status",
        "cs_worker",
    ), "changestream"),
    **dict.fromkeys((
        "FalhaConnector", "KafkaConsumer", "_connector_derrubar_sync", "_connector_restart_sync",
        "_connector_status_sync", "_connectores_do_showcase", "_parse_ts", "classifica_connectors",
        "kafka_consumer", "kafka_consumer_restart", "kafka_restart", "kafka_sse", "kafka_status",
    ), "kafka"),
    **dict.fromkeys((
        "ATLAS_ACCEPT_VERSION", "ATLAS_PROBE_TTL_S", "FAILOVER_EXTENSAO_S", "FAILOVER_TIMEOUT_S",
        "FailoverTracker", "_acompanha_failover", "_atlas_probe_cache", "_atlas_test_failover_sync",
        "_cluster_estado_sync", "_lembra_probe", "failover_tracker", "preflight_atlas_admin",
    ), "atlas_admin"),
    **dict.fromkeys((
        "CONTRATO_EVENTO", "contrato", "falha_connector", "falha_evento_invalido", "falha_failover",
        "falha_failover_status", "falha_schema_incompativel",
    ), "falhas"),
    **dict.fromkeys((
        "ASP_ATRASO_ALERTA_S", "ASP_PIPELINE_SNIPPET", "AspWatcher", "DEFEITOS", "_asp_atraso_s",
        "_asp_reachable", "_asp_restart_from_checkpoint", "_asp_runtime_stats", "_asp_totais",
        "_dlq_resumo", "_doc_invalido", "_reprocessa_dlq", "asp_dlq", "asp_dlq_reprocessar",
        "asp_dlq_resumo", "asp_inject_invalid", "asp_janelas", "asp_restart_checkpoint", "asp_sse",
        "asp_status", "asp_watcher",
    ), "asp"),
    **dict.fromkeys((
        "MAX_DOCS_DIGEST", "_digest_da_fonte", "_digest_fonte_cache", "_fonte_conferivel", "_reconcile_run",
        "reconciliacao",
    ), "conferencia"),
}


class _Pacote(types.ModuleType):
    def __getattr__(self, nome):
        modulo = _DONO.get(nome)
        if modulo is None:
            raise AttributeError(f"module {__name__!r} has no attribute {nome!r}")
        # the package's own submodule, not sys.modules: a re-import elsewhere must not cross the wires
        return getattr(self.__dict__[modulo], nome)

    def __setattr__(self, nome, valor):
        if nome in _DONO:
            raise AttributeError(
                f"{nome!r} mora em {__name__}.{_DONO[nome]}: troque lá, senão quem chama não vê a troca"
            )
        super().__setattr__(nome, valor)


sys.modules[__name__].__class__ = _Pacote
