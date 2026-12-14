"""RunTracker: o que cada execução do gerador escreveu."""

from __future__ import annotations

import threading
from typing import Any

from . import digest

class RunTracker:
    """Contagem idempotente, por execução, dos caminhos observados pela PoV.

    Além da contagem, acumula duas evidências que contagem sozinha não dá:

    * soma em centavos — leitura rápida de volume; sozinha NÃO prova que nada
      foi transformado (mutações compensatórias mantêm a soma).
    * digest de conteúdo — por documento, SHA-256 da forma canônica de todos os
      campos recebidos; agregado em ordem de `endToEndId`. Só bate quando os
      dois caminhos viram os mesmos documentos com o mesmo conteúdo, campo a
      campo. É este, e não a soma, que acusa um valor alterado no caminho.

    Quem chama sem o documento (`doc=None`) registra só `endToEndId` e `valor`;
    o hash cobre então apenas esses dois campos.
    """

    MAX_IDS_PER_CHANNEL = 500_000

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._ids: dict[str, dict[str, dict[str, bytes]]] = {}
        self._duplicates: dict[str, dict[str, int]] = {}
        self._truncated: set[tuple[str, str]] = set()
        self._cents: dict[str, dict[str, int]] = {}
        self._nao_numericos: dict[str, dict[str, int]] = {}
        self._digest_cache: dict[tuple[str, str], tuple[int, str]] = {}

    def record(
        self,
        channel: str,
        run_id: str | None,
        end_to_end_id: str | None,
        valor: Any = None,
        doc: dict[str, Any] | None = None,
    ) -> None:
        chave = digest.chave_e2e(end_to_end_id)
        if not run_id or not chave:
            return
        conteudo = doc if doc is not None else {"endToEndId": end_to_end_id, "valor": valor}
        end_to_end_id = chave
        with self._lock:
            by_channel = self._ids.setdefault(run_id, {})
            ids = by_channel.setdefault(channel, {})
            duplicates = self._duplicates.setdefault(run_id, {})
            if end_to_end_id in ids:
                duplicates[channel] = duplicates.get(channel, 0) + 1
                return
            if len(ids) >= self.MAX_IDS_PER_CHANNEL:
                self._truncated.add((run_id, channel))
                return
            ids[end_to_end_id] = digest.digest_documento(conteudo)
            cents = digest.centavos_de(valor)
            if cents is None:
                nao_num = self._nao_numericos.setdefault(run_id, {})
                nao_num[channel] = nao_num.get(channel, 0) + 1
            else:
                soma = self._cents.setdefault(run_id, {})
                soma[channel] = soma.get(channel, 0) + cents

    def _digest(self, run_id: str, channel: str, ids: dict[str, bytes]) -> str:
        # Cache por tamanho: o mapa só cresce (duplicata não entra), então o
        # mesmo tamanho é o mesmo conteúdo, e a tela consulta a cada 3 s.
        chave = (run_id, channel)
        em_cache = self._digest_cache.get(chave)
        if em_cache and em_cache[0] == len(ids):
            return em_cache[1]
        valor = digest.digest_agregado(ids)
        self._digest_cache[chave] = (len(ids), valor)
        return valor

    def snapshot(self, run_id: str) -> dict[str, Any]:
        with self._lock:
            channels = self._ids.get(run_id, {})
            duplicates = self._duplicates.get(run_id, {})
            cents = self._cents.get(run_id, {})
            nao_num = self._nao_numericos.get(run_id, {})
            return {
                channel: {
                    "unicos": len(ids),
                    "duplicados": duplicates.get(channel, 0),
                    "completo_em_memoria": (run_id, channel) not in self._truncated,
                    "centavos": cents.get(channel, 0),
                    "nao_numericos": nao_num.get(channel, 0),
                    "digest": self._digest(run_id, channel, ids),
                }
                for channel, ids in channels.items()
            }

    def reset(self) -> None:
        with self._lock:
            self._ids.clear()
            self._duplicates.clear()
            self._truncated.clear()
            self._cents.clear()
            self._nao_numericos.clear()
            self._digest_cache.clear()


run_tracker = RunTracker()
