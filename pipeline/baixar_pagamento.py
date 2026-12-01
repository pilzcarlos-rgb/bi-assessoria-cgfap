"""
Baixa do e-Gestor APS o relatório de pagamento completo (o "planilhão", uma linha por município
e parcela) de todas as UF. Serve ao processamento da validação: estrato do IED, classificação
de vínculo e qualidade, quantidades e valores pagos por município, para conferir os totais.

Uso: python pipeline/baixar_pagamento.py --parcelas 202501,202502,...
Gravação: bases/pagamento/<parcela>/<uf>.json.gz
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from baixar_validacao import RAIZ, UFS, get, gravar  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--parcelas", required=True)
    a = ap.parse_args()
    falhas = []
    for p in [x.strip() for x in a.parcelas.split(",") if x.strip()]:
        for uf in UFS:
            try:
                d = get("/financiamento/pagamento", unidadeGeografica="MUNICIPIO", coUf=uf, coUfIbge=uf,
                        nuParcelaInicio=p, nuParcelaFim=p, tipoRelatorio="COMPLETO")
            except Exception as e:  # noqa: BLE001
                falhas.append(f"{p}/{uf}: {e}")
                continue
            n = len((d or {}).get("pagamentos") or [])
            mudou = gravar(RAIZ / "bases" / "pagamento" / p / f"{uf}.json.gz", d)
            print(f"{p} {uf}: {n} municípios{' (gravado)' if mudou else ''}", flush=True)
    if falhas:
        print("FALHAS:", *falhas, sep="\n")


if __name__ == "__main__":
    main()
