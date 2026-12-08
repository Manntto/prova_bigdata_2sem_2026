"""Testes do cálculo do tamanho do pedaço do estágio stream (sem Spark)."""

from src.stream import compute_lines_per_file


def test_amostra_60_linhas_mantem_10():
    assert compute_lines_per_file(60) == 10


def test_escala_5_milhoes_da_250_mil():
    assert compute_lines_per_file(5_000_000) == 250_000


def test_entrada_vazia_e_uma_linha_nao_quebram():
    assert compute_lines_per_file(0) == 10
    assert compute_lines_per_file(1) == 10


def test_numero_de_arquivos_limitado():
    for total in (1, 59, 61, 1_000, 4_999_999, 5_000_001):
        lpf = compute_lines_per_file(total)
        assert -(-total // lpf) <= max(20, -(-total // 10))
