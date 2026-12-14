"""
Testes do módulo Change Streams.

O feed da demo virou SSE e o `id` de cada frame é o que o navegador devolve em
`Last-Event-ID` ao reconectar. O buffer em memória é truncado, então o `id`
precisa ser uma sequência absoluta — um índice de lista muda de significado a
cada descarte e faria a retomada pular ou repetir eventos.

Teste de unidade: não exige Atlas.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))
os.environ.setdefault("MONGO_URI", "mongodb://127.0.0.1:27017")

from routers import change_streams as cs  # noqa: E402


@pytest.fixture(autouse=True)
def estado_limpo():
    cs._state["events"] = []
    cs._state["seq_base"] = 0
    yield
    cs._state["events"] = []
    cs._state["seq_base"] = 0


def test_buffer_mantem_no_maximo_250_eventos():
    for i in range(300):
        cs._append_event({"n": i})
    assert len(cs._state["events"]) == 250


def test_seq_base_acompanha_o_que_foi_descartado():
    """A sequência absoluta do primeiro evento retido não pode ficar em zero."""
    for i in range(300):
        cs._append_event({"n": i})

    base = cs._state["seq_base"]
    assert base == 50
    # O evento na posição 0 da lista é o de sequência absoluta `base`.
    assert cs._state["events"][0] == {"n": 50}


def test_sequencia_absoluta_identifica_o_mesmo_evento_apos_descarte():
    """Regressão: com índice de lista, o id 260 apontaria para outro evento.

    Reproduz o que o SSE faz — guarda o id emitido para um evento e, depois de
    o buffer truncar, resolve esse id de novo pela sequência absoluta.
    """
    for i in range(260):
        cs._append_event({"n": i})

    def resolve(cursor: int):
        base = cs._state["seq_base"]
        eventos = cs._state["events"]
        if cursor < base or cursor >= base + len(eventos):
            return None
        return eventos[cursor - base]

    assert resolve(259) == {"n": 259}

    for i in range(260, 400):
        cs._append_event({"n": i})

    # Mesmo id, mesmo evento: o truncamento moveu a posição na lista (de 259
    # para 109), mas não o significado do id. Com índice de lista, `resolve(259)`
    # devolveria {"n": 409} — um evento que o cliente já teria visto pulado.
    assert cs._state["seq_base"] == 150
    assert resolve(259) == {"n": 259}
    assert resolve(399) == {"n": 399}
    assert resolve(149) is None          # fora do buffer, e isso é explícito
    assert resolve(400) is None          # ainda não existe


def test_generation_antiga_nao_polui_o_feed():
    cs._state["generation"] = 7
    cs._append_event({"n": "atual"}, generation=7)
    cs._append_event({"n": "obsoleto"}, generation=6)
    assert cs._state["events"] == [{"n": "atual"}]


def test_delete_mostra_o_documento_da_pre_image():
    """A coleção liga pre/post-images; o delete deve dizer o que saiu, não só que saiu."""
    prev = {"pagador": "Ana Lima", "recebedor": "Loja X", "valor": 17429.6, "status": "pendente"}
    info = cs._resumo("delete", {}, prev)
    assert "Ana Lima → Loja X" in info["texto"]
    assert info["detalhe"] == "pre-image: R$ 17.429,60 · status pendente"


def test_delete_sem_pre_image_declara_a_ausencia():
    info = cs._resumo("delete", {}, {})
    assert info["detalhe"] == "sem pre-image disponível"


def test_insert_formata_valor_em_pt_br():
    info = cs._resumo("insert", {"pagador": "A", "recebedor": "B", "valor": 1234.5, "tipo": "pix"}, {})
    assert info["detalhe"] == "R$ 1.234,50 via pix"


@pytest.mark.parametrize("valor, esperado", [
    (0, "R$ 0,00"), (7819.85, "R$ 7.819,85"), (1234567.891, "R$ 1.234.567,89"),
    (-50, "-R$ 50,00"), (None, "R$ —"), ("abc", "R$ —"),
])
def test_brl(valor, esperado):
    from formato import brl
    assert brl(valor) == esperado


class _DbLento:
    """Coleção que demora para ser recriada; registra a ordem das operações."""

    def __init__(self):
        self.ordem = []
        self.existe = True

    def list_collection_names(self):
        return ["transacoes_cs_demo"] if self.existe else []

    def __getitem__(self, nome):
        db = self

        class _Col:
            def drop(self):
                db.ordem.append("drop")
                db.existe = False

        return _Col()

    def create_collection(self, nome, **opcoes):
        import time as _t

        _t.sleep(0.3)  # janela em que um segundo /start chegava e o front já disparava inserts
        self.ordem.append("create")
        self.existe = True

    def command(self, *args, **kwargs):
        self.ordem.append(("command",) + args)


def _worker_que_abre(generation, ready):
    ready.set()


def test_dois_start_simultaneos_nao_quebram_a_simulacao(monkeypatch):
    """Duplo clique em "Iniciar simulação": a 2ª chamada espera a 1ª preparar a coleção."""
    import threading

    db = _DbLento()
    monkeypatch.setattr(cs, "db", db)
    monkeypatch.setattr(cs, "_watch_worker", _worker_que_abre)
    cs._state["active"] = False
    respostas, erros = [], []

    def chamar():
        try:
            respostas.append((cs.start_watch()["status"], list(db.ordem)))
        except Exception as e:  # noqa: BLE001
            erros.append(repr(e))

    ts = [threading.Thread(target=chamar) for _ in range(2)]
    [t.start() for t in ts]
    [t.join(5) for t in ts]
    cs._state["active"] = False

    assert not erros
    assert sorted(r[0] for r in respostas) == ["already_watching", "watching"]
    # quem ouviu "already_watching" só recebe resposta depois da coleção recriada
    ja = next(r for r in respostas if r[0] == "already_watching")
    assert "create" in ja[1]


def test_colecao_recriada_por_outro_caminho_ganha_pre_post_images(monkeypatch):
    """Se um insert recria a coleção no meio, o start liga pre/post-images com collMod em vez de 500."""
    from pymongo.errors import OperationFailure

    db = _DbLento()

    def create_que_colide(nome, **opcoes):
        raise OperationFailure("namespace already exists, but with different options", code=48)

    db.create_collection = create_que_colide
    monkeypatch.setattr(cs, "db", db)
    monkeypatch.setattr(cs, "_watch_worker", _worker_que_abre)
    cs._state["active"] = False
    try:
        assert cs.start_watch()["status"] == "watching"
    finally:
        cs._state["active"] = False
    assert ("command", "collMod", "transacoes_cs_demo") in db.ordem
