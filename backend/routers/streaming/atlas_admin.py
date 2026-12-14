"""Admin API do Atlas: failover de teste e sondas."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime
from typing import Any

from . import changestream, comum, config, gerador

logger = logging.getLogger("showcase.streaming")

# ── Failover de primary ─────────────────────────────────────────────────────
#
# A única falha desta PoV que atinge o MongoDB, e não um terceiro. O Atlas
# expõe o teste de failover como operação suportada: ele força uma eleição no
# replica set do cluster de demonstração. A carga continua correndo, o driver
# reabsorve as escritas (`retryWrites` é o padrão), o cursor retoma pelo resume
# token e o connector pelo offset — e a reconciliação tem de fechar em contagem,
# valor e conjunto no fim.
#
# A eleição leva bem mais que a janela de 30 s da demo, então a injeção estica a
# execução. Sem isso o stop automático fecharia a rodada no meio do evento.
FAILOVER_EXTENSAO_S = 150
# Enquanto o cluster não volta para IDLE a eleição ainda está em curso.
FAILOVER_TIMEOUT_S = 600
# Mesma versão usada pelos outros consumidores da Admin API nesta PoV.
ATLAS_ACCEPT_VERSION = "application/vnd.atlas.2025-03-12+json"


class FailoverTracker:
    """Estado do teste de failover, para a tela narrar o evento enquanto ocorre."""

    def __init__(self) -> None:
        self.estado = "ocioso"        # ocioso | em_curso | concluido | falhou
        self.iniciado_em: datetime | None = None
        self.concluido_em: datetime | None = None
        self.detalhe = ""
        self.run_id: str | None = None
        self.erros_no_inicio = 0
        self.erros_durante = 0
        self.eventos_cs_no_inicio = 0
        self.inseridos_no_inicio = 0

    def snapshot(self) -> dict[str, Any]:
        duracao = None
        if self.iniciado_em:
            fim = self.concluido_em or comum._now()
            duracao = round((fim - self.iniciado_em).total_seconds(), 1)
        return {
            "estado": self.estado,
            "detalhe": self.detalhe,
            "run_id": self.run_id,
            "iniciado_em": self.iniciado_em.isoformat() if self.iniciado_em else None,
            "duracao_s": duracao,
            "escritas_rejeitadas": self.erros_durante,
            "escritas_confirmadas": max(gerador.generator.inserted - self.inseridos_no_inicio, 0),
            "eventos_apos_eleicao": max(changestream.cs_worker.events - self.eventos_cs_no_inicio, 0),
        }

    def reset(self) -> None:
        self.__init__()


failover_tracker = FailoverTracker()


def _atlas_test_failover_sync() -> str:
    """Dispara o teste de failover pela Atlas Admin API.

    O recurso mudou de forma entre as versões da API e um projeto pode estar em
    qualquer uma delas, então as formas conhecidas são tentadas em ordem. Só um
    405/404 faz passar para a próxima: erro de credencial ou de access list é
    definitivo e precisa chegar à tela como está, sem ser mascarado pela
    tentativa seguinte.
    """
    import requests
    from requests.auth import HTTPDigestAuth

    auth = HTTPDigestAuth(config.settings.atlas_public_key, config.settings.atlas_private_key)
    base_v2 = (
        f"https://cloud.mongodb.com/api/atlas/v2/groups/{config.settings.atlas_project_id}"
        f"/clusters/{config.settings.atlas_cluster}"
    )
    base_v1 = (
        f"https://cloud.mongodb.com/api/atlas/v1.0/groups/{config.settings.atlas_project_id}"
        f"/clusters/{config.settings.atlas_cluster}"
    )
    candidatos = [
        ("v2/restartPrimaries", f"{base_v2}/restartPrimaries", {"Accept": ATLAS_ACCEPT_VERSION}),
        ("v2/:testFailover", f"{base_v2}:testFailover", {"Accept": ATLAS_ACCEPT_VERSION}),
        ("v1.0/restartPrimaries", f"{base_v1}/restartPrimaries", {}),
    ]

    ultimo = ""
    for nome, url, headers in candidatos:
        resp = requests.post(url, auth=auth, headers=headers, timeout=30)
        if 200 <= resp.status_code < 300:
            logger.info("Teste de failover aceito pelo Atlas via %s", nome)
            return nome
        detalhe = ""
        try:
            corpo = resp.json()
            detalhe = corpo.get("detail") or corpo.get("errorCode") or ""
        except ValueError:
            detalhe = resp.text[:200]
        ultimo = f"HTTP {resp.status_code} {detalhe}".strip()
        if resp.status_code not in (404, 405):
            raise RuntimeError(ultimo)
    raise RuntimeError(ultimo or "nenhuma forma conhecida do recurso foi aceita")


# A sondagem da Admin API custa dois round-trips (autenticação digest), e o
# pré-voo é chamado pelo cabeçalho da aplicação. Sem cache ele levou /preflight
# de ~1 s para ~6 s numa rede de 250 ms de RTT — a checagem que existe para a
# demo não quebrar não pode ser o que deixa a demo lenta. Mesmo padrão do tier.
_atlas_probe_cache: dict[str, Any] = {"ts": 0.0, "dados": None}
ATLAS_PROBE_TTL_S = 60


def preflight_atlas_admin() -> dict[str, Any]:
    """A Admin API responde de verdade, deste IP, com estas chaves?

    Conferir apenas se a credencial está no `.env` deixava o pré-voo verde
    enquanto a API recusava toda chamada — e a tela caía em silêncio para o tier
    do `.env` (`fonte: env (HTTPError)`). Na prática o Online Archive e o teste
    de failover quebrariam no palco, depois do pré-voo ter dito que estava tudo
    pronto. O IP de saída muda ao ligar ou desligar VPN, então este é o check
    que mais falha na vida real, e o mais barato de fazer certo.
    """
    if not config.settings.atlas_configured:
        return {"ok": False, "message": "opcional; módulo Online Archive ficará limitado"}

    agora = time.monotonic()
    if _atlas_probe_cache["dados"] and agora - _atlas_probe_cache["ts"] < ATLAS_PROBE_TTL_S:
        return _atlas_probe_cache["dados"]

    import requests
    from requests.auth import HTTPDigestAuth

    try:
        resp = requests.get(
            f"https://cloud.mongodb.com/api/atlas/v2/groups/{config.settings.atlas_project_id}"
            f"/clusters/{config.settings.atlas_cluster}",
            auth=HTTPDigestAuth(config.settings.atlas_public_key, config.settings.atlas_private_key),
            headers={"Accept": ATLAS_ACCEPT_VERSION},
            # Curto de propósito: o pré-voo prefere dizer "inalcançável" rápido a
            # segurar o cabeçalho da aplicação esperando a Admin API.
            timeout=5,
        )
    except requests.RequestException as exc:
        return _lembra_probe({"ok": False, "message": f"inalcançável ({type(exc).__name__})"})

    if 200 <= resp.status_code < 300:
        return _lembra_probe({"ok": True, "message": "credenciais válidas e IP autorizado"})

    detalhe = ""
    try:
        detalhe = resp.json().get("detail") or ""
    except ValueError:
        pass
    if resp.status_code in (401, 403):
        return _lembra_probe({
            "ok": False,
            # A mensagem do Atlas já traz o IP recusado: repassar é mais útil que
            # traduzir, porque é ele que precisa entrar na access list.
            "message": (
                f"recusada: {detalhe or 'credencial ou IP não autorizado'} "
                "— Atlas → Access Manager → API Keys → Access List"
            ),
        })
    return _lembra_probe({"ok": False, "message": f"HTTP {resp.status_code} {detalhe}".strip()})


def _lembra_probe(resultado: dict[str, Any]) -> dict[str, Any]:
    _atlas_probe_cache.update(ts=time.monotonic(), dados=resultado)
    return resultado


def _cluster_estado_sync() -> str | None:
    import requests
    from requests.auth import HTTPDigestAuth

    try:
        resp = requests.get(
            f"https://cloud.mongodb.com/api/atlas/v2/groups/{config.settings.atlas_project_id}"
            f"/clusters/{config.settings.atlas_cluster}",
            auth=HTTPDigestAuth(config.settings.atlas_public_key, config.settings.atlas_private_key),
            headers={"Accept": "application/vnd.atlas.2025-03-12+json"},
            timeout=10,
        )
        resp.raise_for_status()
        return resp.json().get("stateName")
    except Exception:  # noqa: BLE001 - o acompanhamento é best-effort
        return None


async def _acompanha_failover() -> None:
    """Segue o cluster até ele voltar a IDLE e fecha a narrativa na tela."""
    limite = time.monotonic() + FAILOVER_TIMEOUT_S
    try:
        # Uma pausa antes da primeira leitura: o Atlas leva alguns segundos para
        # sair de IDLE, e perguntar cedo demais concluiria o evento na hora.
        await asyncio.sleep(15)
        while time.monotonic() < limite:
            estado = await asyncio.to_thread(_cluster_estado_sync)
            failover_tracker.erros_durante = max(
                gerador.generator.write_errors - failover_tracker.erros_no_inicio, 0
            )
            if estado == "IDLE":
                failover_tracker.estado = "concluido"
                failover_tracker.concluido_em = comum._now()
                failover_tracker.detalhe = (
                    "Eleição concluída e cluster de volta em IDLE. Confira a reconciliação: "
                    "ela precisa fechar em contagem, valor e conjunto."
                )
                return
            await asyncio.sleep(10)
        failover_tracker.estado = "concluido"
        failover_tracker.concluido_em = comum._now()
        failover_tracker.detalhe = (
            "Acompanhamento encerrado por tempo; verifique o estado do cluster no Atlas."
        )
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 - acompanhar não pode derrubar a demo
        logger.exception("Falha ao acompanhar o failover")
        failover_tracker.estado = "concluido"
        failover_tracker.concluido_em = comum._now()
        failover_tracker.detalhe = "Não foi possível acompanhar o estado do cluster."
