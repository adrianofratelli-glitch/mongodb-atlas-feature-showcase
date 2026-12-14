"""Forma canônica e digest de documentos (funções puras)."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from bson import Decimal128

def centavos_de(valor: Any) -> int | None:
    """Valor monetário em centavos inteiros, ou None se não for numérico.

    Centavo inteiro, e não float, porque a conferência de valor da reconciliação
    precisa ser uma igualdade exata: somar 60 mil doubles em três caminhos
    diferentes produz resíduo na última casa, e um resíduo na tela é
    indistinguível de divergência real.

    None é resposta legítima: o evento inválido injetado de propósito grava
    `valor` como texto. Ele conta no total de documentos, não na soma.
    """
    if isinstance(valor, Decimal128):
        valor = valor.to_decimal()
    if isinstance(valor, bool) or valor is None:
        return None
    if isinstance(valor, (int, Decimal, float)):
        try:
            return int((Decimal(str(valor)) * 100).to_integral_value(rounding=ROUND_HALF_UP))
        except (InvalidOperation, ValueError):
            return None
    return None


def _valor_json(valor: Any) -> Any:
    """Normaliza o `valor` que chega pelo Kafka para algo que `centavos_de` entenda.

    O connector serializa `Decimal128` em JSON estendido (`{"$numberDecimal": …}`)
    ou como string decimal, conforme o modo de saída configurado. Os dois viram
    Decimal aqui. O que não for número continua não sendo — é assim que o evento
    inválido injetado de propósito segue fora da soma, e não por acidente.
    """
    if isinstance(valor, dict):
        valor = valor.get("$numberDecimal", valor.get("$numberDouble", valor.get("$numberLong")))
    if isinstance(valor, str):
        try:
            return Decimal(valor)
        except InvalidOperation:
            return None
    return valor


def _digest_de(end_to_end_id: str) -> int:
    """8 bytes de blake2b do identificador (legado: digest XOR do conjunto)."""
    return int.from_bytes(hashlib.blake2b(end_to_end_id.encode(), digest_size=8).digest(), "big")


# ---------------------------------------------------------------------------
# Digest de conteúdo por documento
# ---------------------------------------------------------------------------
# A soma em centavos não prova que nenhum valor foi transformado: [10, 20] e
# [11, 19] somam o mesmo, e um XOR dos identificadores não olha valor nenhum.
# O que prova é comparar cada documento inteiro. Cada caminho calcula, por
# documento, um SHA-256 da forma canônica do conteúdo; o digest da execução é
# um SHA-256 sobre os pares (endToEndId, hash) ordenados por endToEndId. Ele só
# bate quando os dois lados viram os mesmos documentos com o mesmo conteúdo.
#
# Forma canônica: o mesmo documento chega como BSON (fonte, Change Streams) e
# como JSON estendido (Kafka Connector, `output.format.value=json`). A
# canonicalização compara o VALOR, não a codificação: número vira decimal
# normalizado (Decimal128 "12.30", double 12.3 e {"$numberDecimal": "12.30"} são
# o mesmo valor), data vira milissegundos UTC, ObjectId vira hex, chaves ficam
# ordenadas. Consequência declarada: uma troca de tipo numérico que preserva o
# valor (int 5 → double 5.0) não é acusada; qualquer mudança de valor, campo
# acrescentado, removido ou renomeado é.
_EXT_NUM = ("$numberDecimal", "$numberDouble", "$numberLong", "$numberInt")


def _num_canonico(valor: Any) -> str:
    try:
        d = Decimal(str(valor))
    except (InvalidOperation, ValueError):
        return f"n:{valor}"
    if not d.is_finite():
        return f"n:{d}"
    d = d.normalize()
    return "n:" + (format(d, "f") if d != 0 else "0")


def _ms_de_data(valor: Any) -> int | None:
    if isinstance(valor, datetime):
        v = valor if valor.tzinfo else valor.replace(tzinfo=timezone.utc)
        return int(round(v.timestamp() * 1000))
    if isinstance(valor, bool):
        return None
    if isinstance(valor, (int, float)):
        return int(valor)
    if isinstance(valor, dict) and "$numberLong" in valor:
        try:
            return int(valor["$numberLong"])
        except (TypeError, ValueError):
            return None
    if isinstance(valor, str):
        try:
            return _ms_de_data(datetime.fromisoformat(valor.replace("Z", "+00:00")))
        except ValueError:
            return None
    return None


def _canonico(valor: Any) -> Any:
    """Valor em forma canônica, idêntica para BSON e para JSON estendido."""
    if isinstance(valor, Decimal128):
        return _num_canonico(valor.to_decimal())
    if isinstance(valor, bool) or valor is None:
        return valor
    if isinstance(valor, (int, float, Decimal)):
        return _num_canonico(valor)
    if isinstance(valor, datetime):
        return f"d:{_ms_de_data(valor)}"
    if isinstance(valor, str):
        return valor
    if isinstance(valor, dict):
        if len(valor) == 1:
            (chave, interno), = valor.items()
            if chave in _EXT_NUM:
                return _num_canonico(interno)
            if chave == "$date":
                ms = _ms_de_data(interno)
                if ms is not None:
                    return f"d:{ms}"
            if chave == "$oid":
                return f"o:{str(interno).lower()}"
        return {str(k): _canonico(v) for k, v in valor.items()}
    if isinstance(valor, (list, tuple)):
        return [_canonico(v) for v in valor]
    # ObjectId e afins: a representação textual é a forma estável.
    nome = type(valor).__name__
    if nome == "ObjectId":
        return f"o:{str(valor).lower()}"
    return f"{nome}:{valor}"


# Prefixo de controle: um id textual real nunca começa com ele.
_PREFIXO_NAO_TEXTUAL = "\x1f"


def chave_e2e(valor: Any) -> str | None:
    """Chave de `endToEndId` igual nos três caminhos.

    Texto fica como está. O lote de inválidos grava id numérico, que chega como
    `Int64` pelo change stream e como `{"$numberLong": ...}` pelo connector: a forma
    canônica dá a mesma chave aos dois (e um dict nunca vira chave de dict).
    """
    if isinstance(valor, str):
        return valor or None
    if valor is None:
        return None
    return _PREFIXO_NAO_TEXTUAL + json.dumps(_canonico(valor), sort_keys=True, ensure_ascii=False)


def digest_documento(doc: dict[str, Any]) -> bytes:
    """SHA-256 (16 bytes) da forma canônica de TODOS os campos do documento."""
    canon = json.dumps(_canonico(doc), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canon.encode("utf-8")).digest()[:16]


def digest_agregado(por_id: dict[str, bytes]) -> str:
    """SHA-256 sobre (endToEndId, hash do documento) em ordem de endToEndId.

    As chaves vêm de `chave_e2e` (sempre texto). O filtro é defesa: misturar
    tipos quebrava o `sorted` e a reconciliação voltava 500.
    """
    h = hashlib.sha256()
    for e2e in sorted(k for k in por_id if isinstance(k, str)):
        h.update(e2e.encode("utf-8"))
        h.update(b"\x00")
        h.update(por_id[e2e])
    return h.hexdigest()[:32]
