"""Testes da API (estágio api).

Sem dependência nova: sobe a API real (src/api.py) em subprocesso, numa porta
livre, e consulta via urllib. Os 4 arquivos de entrada são gerados num
tmp_path a partir de fixtures escritas à mão (sem Spark).
"""

import hashlib
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

import pytest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
API_PY = os.path.join(RAIZ, "src", "api.py")

# Fixtures: valores em CSV sem 2 casas de propósito (a API deve formatar).
REVENUE_CSV = (
    "category,revenue\n"
    "Livros,1200.5\n"
    "Casa,300.00\n"
    "Eletrônicos,5000.126\n"
    "Moda,300.1\n"
)
TOP_CSV = (
    "category,revenue,rank\n"
    "Eletrônicos,5000.13,1\n"
    "Livros,1200.50,2\n"
    "Moda,300.10,3\n"
    "Casa,300.00,4\n"
)
# Fora de ordem de rank e com revenue/pct_share sem 2 casas.
DASHBOARD_CSV = (
    "category,revenue,rank,pct_share\n"
    "Livros,1200.50,2,19.2\n"
    "Eletrônicos,5000.13,1,79.99\n"
    "Casa,300.00,4,4.8\n"
    "Moda,300.10,3,4.8\n"
)
# Chaves fora de ordem de propósito.
SUMMARY = {
    "top_category": "Eletrônicos",
    "ml_accuracy": 0.9123,
    "event_counts": {"view": 10, "purchase": 3, "add_to_cart": 5},
    "usuarios_com_receita": 2,
    "categorias_ranqueadas": ["Eletrônicos", "Livros", "Moda", "Casa"],
    "products_por_categoria": {"Moda": 2, "Casa": 1},
    "sentiment_counts": {"pos": 4, "neu": 1, "neg": 2},
}

ARQUIVOS = [
    "revenue_by_category.csv",
    "top_categories.csv",
    "dashboard_dataset.csv",
    "pipeline_summary.json",
]


def _porta_livre() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _hashes(diretorio):
    resultado = {}
    for nome in sorted(os.listdir(diretorio)):
        with open(os.path.join(diretorio, nome), "rb") as fh:
            resultado[nome] = hashlib.sha256(fh.read()).hexdigest()
    return resultado


def _get(base, caminho, metodo="GET"):
    """Retorna (status, corpo_bytes, headers)."""
    req = urllib.request.Request(base + caminho, method=metodo,
                                 data=b"" if metodo == "POST" else None)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.read(), resp.headers
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), exc.headers


def _json(base, caminho, metodo="GET"):
    status, corpo, _ = _get(base, caminho, metodo)
    return status, json.loads(corpo.decode("utf-8"))


def _json_pares(corpo: bytes):
    """Decodifica preservando a ordem em que as chaves chegaram."""
    return json.loads(corpo.decode("utf-8"), object_pairs_hook=lambda p: p)


def _pares_ordenados(obj):
    if isinstance(obj, list) and obj and all(isinstance(p, tuple) for p in obj):
        chaves = [k for k, _ in obj]
        return chaves == sorted(chaves) and all(
            _pares_ordenados(v) for _, v in obj)
    if isinstance(obj, list):
        return all(_pares_ordenados(v) for v in obj)
    return True


@pytest.fixture(scope="module")
def entrada(tmp_path_factory):
    d = tmp_path_factory.mktemp("entrada_api")
    (d / "revenue_by_category.csv").write_text(REVENUE_CSV, encoding="utf-8")
    (d / "top_categories.csv").write_text(TOP_CSV, encoding="utf-8")
    (d / "dashboard_dataset.csv").write_text(DASHBOARD_CSV, encoding="utf-8")
    (d / "pipeline_summary.json").write_text(
        json.dumps(SUMMARY, ensure_ascii=False), encoding="utf-8")
    return str(d)


@pytest.fixture(scope="module")
def servidor(entrada):
    """Sobe a API real e devolve (url_base, hashes_antes)."""
    antes = _hashes(entrada)
    porta = _porta_livre()
    proc = subprocess.Popen(
        [sys.executable, API_PY, "--input", entrada, "--port", str(porta)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    base = f"http://127.0.0.1:{porta}"
    limite = time.time() + 30
    pronto = False
    while time.time() < limite:
        if proc.poll() is not None:
            break
        try:
            if _get(base, "/health")[0] == 200:
                pronto = True
                break
        except (urllib.error.URLError, ConnectionError, OSError):
            time.sleep(0.2)
    if not pronto:
        proc.kill()
        pytest.fail("API não ficou pronta em 30 s")
    yield base, antes
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()


@pytest.fixture(scope="module")
def base(servidor):
    return servidor[0]


def test_health(base):
    assert _json(base, "/health") == (200, {"status": "ok"})


def test_receita_por_categoria_ordenada_com_duas_casas(base):
    status, corpo = _json(base, "/receita-por-categoria")
    assert status == 200
    assert corpo == [
        {"category": "Casa", "revenue": "300.00"},
        {"category": "Eletrônicos", "revenue": "5000.13"},
        {"category": "Livros", "revenue": "1200.50"},
        {"category": "Moda", "revenue": "300.10"},
    ]
    assert all(isinstance(r["revenue"], str) for r in corpo)


def test_receita_categoria_existente(base):
    assert _json(base, "/receita-por-categoria/Livros") == (
        200, {"category": "Livros", "revenue": "1200.50"})


def test_receita_categoria_com_acento_url_encoded(base):
    caminho = "/receita-por-categoria/" + quote("Eletrônicos")
    assert _json(base, caminho) == (
        200, {"category": "Eletrônicos", "revenue": "5000.13"})


@pytest.mark.parametrize("nome", ["Inexistente", "livros", " Livros", "LIVROS"])
def test_receita_categoria_inexistente_ou_busca_nao_exata_404(base, nome):
    status, corpo = _json(base, "/receita-por-categoria/" + quote(nome))
    assert status == 404
    assert list(corpo.keys()) == ["erro"]
    assert isinstance(corpo["erro"], str) and corpo["erro"]


def test_top_categorias(base):
    status, corpo = _json(base, "/top-categorias")
    assert status == 200
    assert [r["rank"] for r in corpo] == [1, 2, 3, 4]
    assert all(type(r["rank"]) is int for r in corpo)
    assert corpo[0] == {"category": "Eletrônicos", "revenue": "5000.13",
                        "rank": 1, "pct_share": "79.99"}
    assert corpo[1]["pct_share"] == "19.20"
    assert corpo[3]["pct_share"] == "4.80"
    for r in corpo:
        assert isinstance(r["revenue"], str) and isinstance(r["pct_share"], str)
        assert len(r["revenue"].split(".")[1]) == 2
        assert len(r["pct_share"].split(".")[1]) == 2


def test_resumo_igual_ao_pipeline_summary(base, entrada):
    with open(os.path.join(entrada, "pipeline_summary.json"),
              encoding="utf-8") as fh:
        esperado = json.load(fh)
    assert _json(base, "/resumo") == (200, esperado)


def test_rota_inexistente_404(base):
    status, corpo = _json(base, "/nao-existe")
    assert status == 404
    assert list(corpo.keys()) == ["erro"]


def test_metodo_nao_permitido_405(base):
    status, corpo = _json(base, "/health", metodo="POST")
    assert status == 405
    assert list(corpo.keys()) == ["erro"]
    assert isinstance(corpo["erro"], str) and corpo["erro"]


@pytest.mark.parametrize("caminho", [
    "/health", "/receita-por-categoria", "/receita-por-categoria/Livros",
    "/receita-por-categoria/Nada", "/top-categorias", "/resumo", "/nao-existe",
])
def test_chaves_ordenadas_e_utf8(base, caminho):
    _, corpo, _ = _get(base, caminho)
    texto = corpo.decode("utf-8")  # JSON em UTF-8
    assert _pares_ordenados(_json_pares(corpo))
    assert "\\u" not in texto  # acentos não escapados


def test_resumo_chaves_ordenadas_na_ordem_do_corpo(base):
    _, corpo, _ = _get(base, "/resumo")
    pares = _json_pares(corpo)
    assert [k for k, _ in pares] == sorted(SUMMARY.keys())


def test_requisicoes_concorrentes(base):
    caminhos = ["/health", "/receita-por-categoria", "/top-categorias",
                "/resumo", "/receita-por-categoria/Casa"]
    pedidos = [caminhos[i % len(caminhos)] for i in range(20)]
    with ThreadPoolExecutor(max_workers=20) as pool:
        resultados = list(pool.map(lambda c: _get(base, c)[0], pedidos))
    assert resultados == [200] * 20


def test_api_so_le_nao_modifica_entrada(servidor, entrada):
    base, antes = servidor
    for c in ["/health", "/receita-por-categoria", "/top-categorias",
              "/resumo", "/receita-por-categoria/Nada"]:
        _get(base, c)
    _get(base, "/health", metodo="POST")
    assert _hashes(entrada) == antes
    assert sorted(os.listdir(entrada)) == sorted(ARQUIVOS)


def test_arquivo_ausente_falha_com_codigo_diferente_de_zero(tmp_path):
    proc = subprocess.run(
        [sys.executable, API_PY, "--input", str(tmp_path), "--port",
         str(_porta_livre())],
        capture_output=True, timeout=30)
    assert proc.returncode != 0
