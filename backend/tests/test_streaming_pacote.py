"""Contrato do pacote routers.streaming (dividido de um único arquivo).

Cada nome de topo mora em um submódulo; os demais o leem como atributo (`config.X`), então a troca feita no dono
vale para todos os chamadores. O pacote resolve leitura no dono e recusa troca em si mesmo, para que um teste não
passe sem testar nada.
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from routers import streaming  # noqa: E402


def test_leitura_pelo_pacote_resolve_no_dono_com_o_valor_atual(monkeypatch):
    sentinela = object()
    monkeypatch.setattr(streaming.conexao, "sdb", sentinela)
    assert streaming.sdb is sentinela


def test_troca_no_pacote_e_recusada_com_o_dono_na_mensagem():
    with pytest.raises(AttributeError, match=r"routers\.streaming\.conexao"):
        streaming.sdb = object()


def test_troca_no_dono_vale_para_chamador_de_outro_submodulo(monkeypatch):
    # asp lê config.ASP_ENABLED em tempo de chamada, não uma cópia
    monkeypatch.setattr(streaming.config, "ASP_ENABLED", True)
    assert streaming.asp.config.ASP_ENABLED is True


def test_todo_nome_do_mapa_existe_no_dono():
    for nome, modulo in streaming._DONO.items():
        assert hasattr(getattr(streaming, modulo), nome), f"{nome} não está em {modulo}"


def test_as_33_rotas_do_streaming_continuam_no_app():
    import main

    caminhos = [c for c in main.app.openapi()["paths"] if c.startswith("/streaming")]
    assert len(caminhos) == 33  # mesmo número de antes da divisão
    assert "/streaming/generator/start" in caminhos and "/streaming/reconciliacao" in caminhos


def test_todo_nome_de_topo_dos_submodulos_esta_no_mapa():
    import ast
    from pathlib import Path

    pasta = Path(streaming.__file__).parent
    faltando = []
    for arquivo in sorted(pasta.glob("*.py")):
        if arquivo.stem == "__init__":
            continue
        for no in ast.parse(arquivo.read_text(encoding="utf-8")).body:
            if isinstance(no, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                nomes = [no.name]
            elif isinstance(no, (ast.Assign, ast.AnnAssign)):
                alvos = no.targets if isinstance(no, ast.Assign) else [no.target]
                nomes = [a.id for a in alvos if isinstance(a, ast.Name)]
            else:
                continue
            for nome in nomes:
                if nome not in {"router", "logger"} and streaming._DONO.get(nome) != arquivo.stem:
                    faltando.append(f"{arquivo.stem}.{nome}")
    assert not faltando, f"registre em _DONO (routers/streaming/__init__.py): {faltando}"
