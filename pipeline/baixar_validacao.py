"""
Baixa do e-Gestor APS (Relatórios Públicos, sem login) o relatório detalhado de validação
do pagamento, equipe por equipe (e agente por agente), para as seis estratégias do
diagnóstico de suspensões: eSF, eAP, eSB 40h, eSB CH diferenciada, eMulti e ACS.

É a mesma informação que o site mostra em Financiamento APS > município > componente >
"Detalhar", com as colunas de validação (stEquipeAtiva, stSuspensaoProducao, stPagamento...).

Uso:
    python pipeline/baixar_validacao.py --sonda                      # 1 município, 1 parcela, guarda amostras
    python pipeline/baixar_validacao.py --parcela 202503             # todos os municípios da parcela
    python pipeline/baixar_validacao.py --parcela 202503 --uf 43     # só uma UF

Gravação: bases/validacao/<parcela>/<estrategia>/<uf>.json.gz (lista de registros como vieram,
sem nome, CPF nem CNS; o CPF/CNS do ACS vira uma chave HMAC quando CHAVE_ANONIMIZACAO existe).

Fonte: https://relatorioaps-prd.saude.gov.br (API pública usada pelo próprio site).
O ambiente do Claude não alcança essa API; rode no GitHub Actions.
"""
import argparse
import collections
import concurrent.futures as cf
import gzip
import hashlib
import hmac
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

API = "https://relatorioaps-prd.saude.gov.br"
RAIZ = Path(__file__).resolve().parent.parent
DESTINO = RAIZ / "bases" / "validacao"
SONDA = RAIZ / "pipeline" / "sonda"
CABECALHO = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "pt-BR,pt;q=0.9",
    "User-Agent": "bi-assessoria-cgfap (dados publicos da APS)",
}
UFS = ["11", "12", "13", "14", "15", "16", "17", "21", "22", "23", "24", "25", "26", "27", "28", "29",
       "31", "32", "33", "35", "41", "42", "43", "50", "51", "52", "53"]

# estratégia -> (plano orçamentário, códigos de componente aceitos, na ordem de preferência)
ESTRATEGIAS = {
    "esf": (8, [48]),
    "eap": (8, [49]),
    "esb40": (10, [5]),
    "esbchdif": (10, [37]),
    "emulti": (9, [42]),
    "acs": (2, [31, 12]),
}

PESSOAL = re.compile(r"(cpf|cns|noprof|nomeprof|noprofissional|dtnasc|nascimento)", re.I)
CHAVE = os.environ.get("CHAVE_ANONIMIZACAO", "").encode()
TENTATIVAS = 3


def get(caminho, _tentativas=None, **params):
    url = f"{API}{caminho}"
    if params:
        url += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    erro = None
    for tentativa in range(_tentativas or TENTATIVAS):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=CABECALHO), timeout=180) as r:
                corpo = r.read().decode("utf-8")
                return json.loads(corpo) if corpo.strip() else None
        except urllib.error.HTTPError as e:
            erro = f"HTTP {e.code}"
            if e.code in (400, 404):
                break
        except Exception as e:  # noqa: BLE001
            erro = e
        time.sleep(2 * (tentativa + 1))
    raise RuntimeError(f"{url}: {erro}")


def limpar(reg):
    """Tira dados pessoais. CPF/CNS viram chave HMAC (estável no ano) se houver segredo."""
    novo = {}
    for k, v in reg.items():
        if PESSOAL.search(k):
            if CHAVE and v not in (None, "") and re.search(r"(cpf|cns)", k, re.I):
                dig = re.sub(r"\D", "", str(v))
                novo[f"chave_{k}"] = hmac.new(CHAVE, dig.encode(), hashlib.sha256).hexdigest()[:20]
                novo[f"chave_{k}_mascarado"] = "*" in str(v)
            continue
        novo[k] = v
    return novo


def registros(resposta):
    """A resposta do detalhamento pode vir como lista ou como objeto com listas dentro."""
    if resposta is None:
        return {}
    if isinstance(resposta, list):
        return {"registros": resposta}
    listas = {k: v for k, v in resposta.items() if isinstance(v, list)}
    # eMulti: as listas vêm dentro de "validacoes" (equipes, vínculos, carga horária e CBO)
    for k, v in resposta.items():
        if isinstance(v, dict):
            for k2, v2 in v.items():
                if isinstance(v2, list):
                    listas[k2 if k2 not in listas else f"{k}_{k2}"] = v2
    escalares = {k: v for k, v in resposta.items() if not isinstance(v, (list, dict))}
    for k, v in resposta.items():
        if isinstance(v, dict) and not any(isinstance(x, list) for x in v.values()):
            escalares.update({f"{k}_{k2}": v2 for k2, v2 in v.items() if not isinstance(v2, (list, dict))})
    if escalares:
        listas["_resumo"] = [escalares]
    return listas


def municipios_da_parcela(parcela, uf):
    d = get("/financiamento/pagamento", unidadeGeografica="MUNICIPIO", coUf=uf, coUfIbge=uf,
            nuParcelaInicio=parcela, nuParcelaFim=parcela, tipoRelatorio="AGRUPADO")
    return [{"ibge": a["coMunicipioIbge"], "comp": a["nuCompCnes"], "processo": a["coProcesso"],
             "pos": {p["coSeqPlanoOrcamentario"] for p in a.get("listaPagamentoPlanoOrcamentario") or []}}
            for a in (d or {}).get("agrupamentos") or []]


_cache_comp = {}


def componentes(processo, po):
    chave = (processo, po)
    if chave not in _cache_comp:
        _cache_comp[chave] = get("/financiamento/pagamento/componente-pagamento",
                                 coProcesso=processo, coPlanoOrcamentario=po) or []
    return _cache_comp[chave]


def detalhar(parcela, mun, estrategia, tentativas=None):
    po, codigos = ESTRATEGIAS[estrategia]
    if po not in mun["pos"]:
        return None, "sem plano orçamentário"
    lista = componentes(mun["processo"], po)
    comp = next((c for cod in codigos for c in lista if c.get("coComponentePagamento") == cod), None)
    if comp is None:
        return None, "sem componente"
    params = dict(nuParcela=parcela, nuCompCnes=mun["comp"], coMunicipio=mun["ibge"],
                  coComponentePagamento=comp["coComponentePagamento"], coProcesso=mun["processo"],
                  coProcessoPagamento=comp.get("coProcessoPagamento"),
                  coProcessoValidacao=comp.get("coProcessoValidacao"), coPlanoOrcamentario=po)
    # a eSB 40h responde HTTP 500 no detalhamento público (dez/2026): uma tentativa só
    return get("/financiamento/pagamento/municipio/relatorio-detalhado",
               _tentativas=tentativas or (1 if estrategia == "esb40" else None), **params), comp


def gravar(alvo, dados):
    novo = json.dumps(dados, ensure_ascii=False, sort_keys=True).encode("utf-8")
    if alvo.exists() and gzip.decompress(alvo.read_bytes()) == novo:
        return False
    alvo.parent.mkdir(parents=True, exist_ok=True)
    alvo.write_bytes(gzip.compress(novo, mtime=0))
    return True


def sonda_varios(parcela, lista):
    for ibge in lista.split(","):
        sonda(parcela, ibge.strip())


def sonda(parcela, ibge):
    """Baixa um município e guarda amostras legíveis, para conferir o formato."""
    SONDA.mkdir(parents=True, exist_ok=True)
    uf = ibge[:2]
    muns = municipios_da_parcela(parcela, uf)
    print(f"AGRUPADO {uf}/{parcela}: {len(muns)} municípios")
    mun = next(m for m in muns if m["ibge"] == ibge)
    mun_j = {**mun, "pos": sorted(mun["pos"])}
    saida = {"municipio": mun_j, "componentes": {}, "detalhes": {}}
    for po in sorted(mun["pos"]):
        saida["componentes"][po] = componentes(mun["processo"], po)
    for est in ESTRATEGIAS:
        t = time.time()
        try:
            resp, comp = detalhar(parcela, mun, est)
        except Exception as e:  # noqa: BLE001
            saida["detalhes"][est] = {"erro": str(e)}
            print(f"{est}: ERRO {e} ({time.time() - t:.1f}s)", flush=True)
            continue
        print(f"{est}: {time.time() - t:.1f}s", flush=True)
        regs = registros(resp)
        saida["detalhes"][est] = {
            "componente": comp,
            "listas": {k: {"n": len(v), "campos": sorted({c for r in v[:200] for c in r}) if v and isinstance(v[0], dict) else None,
                           "amostra": [limpar(r) if isinstance(r, dict) else r for r in v[:15]]}
                       for k, v in regs.items()},
        }
        print(f"{est}: " + ", ".join(f"{k}={len(v)}" for k, v in regs.items()))
    (SONDA / f"sonda_{ibge}_{parcela}.json").write_text(json.dumps(saida, ensure_ascii=False, indent=1, default=str))


def baixar(parcela, ufs, paralelo, forcar=False):
    resumo = {}
    for uf in ufs:
        if not forcar and all((DESTINO / parcela / est / f"{uf}.json.gz").exists() for est in ESTRATEGIAS):
            print(f"{parcela} UF {uf}: já baixada")
            continue
        muns = municipios_da_parcela(parcela, uf)
        if not muns:
            print(f"{parcela} UF {uf}: parcela sem dados")
            continue
        for po in {po for m in muns for po in m["pos"]} & {v[0] for v in ESTRATEGIAS.values()}:
            for proc in {m["processo"] for m in muns}:
                componentes(proc, po)
        por_est = {est: {} for est in ESTRATEGIAS}
        falhas = []

        def tarefa(args):
            m, est = args
            try:
                resp, _ = detalhar(parcela, m, est)
                return m["ibge"], est, registros(resp), None
            except Exception as e:  # noqa: BLE001
                return m["ibge"], est, None, str(e)

        t0 = time.time()
        with cf.ThreadPoolExecutor(paralelo) as ex:
            for n, (ibge, est, regs, erro) in enumerate(ex.map(tarefa, [(m, e) for m in muns for e in ESTRATEGIAS]), 1):
                if n % 300 == 0:
                    print(f"  {uf}: {n}/{len(muns) * len(ESTRATEGIAS)} em {time.time() - t0:.0f}s, falhas {len(falhas)}", flush=True)
                if erro:
                    falhas.append(f"{ibge}/{est}: {erro}")
                    continue
                for nome, lista in (regs or {}).items():
                    por_est[est].setdefault(nome, []).extend(limpar(r) if isinstance(r, dict) else r for r in lista)
        for est, listas in por_est.items():
            alvo = DESTINO / parcela / est / f"{uf}.json.gz"
            mudou = gravar(alvo, {"parcela": parcela, "uf": uf, "listas": listas})
            resumo[f"{uf}/{est}"] = {k: len(v) for k, v in listas.items()}
        print(f"{parcela} UF {uf}: {len(muns)} municípios, falhas {len(falhas)}", flush=True)
        if falhas:
            gravar(DESTINO / parcela / "_falhas" / f"{uf}.json.gz", falhas)
        gravar(DESTINO / parcela / "_resumo" / f"{uf}.json.gz", {k: v for k, v in resumo.items() if k.startswith(uf + "/")})


def repescar(parcela, ufs, paralelo):
    """Tenta de novo o que falhou (em geral a eSB 40h, que responde HTTP 500 de forma intermitente)."""
    for uf in ufs:
        alvo_f = DESTINO / parcela / "_falhas" / f"{uf}.json.gz"
        if not alvo_f.exists():
            continue
        falhas = json.loads(gzip.decompress(alvo_f.read_bytes()))
        pend = [(f.split("/")[0], f.split("/")[1].split(":")[0]) for f in falhas]
        muns = {m["ibge"]: m for m in municipios_da_parcela(parcela, uf)}
        novos = collections.defaultdict(dict)
        resta = []

        def tarefa(args):
            ibge, est = args
            try:
                resp, _ = detalhar(parcela, muns[ibge], est, tentativas=3)
                return ibge, est, registros(resp), None
            except Exception as e:  # noqa: BLE001
                return ibge, est, None, str(e)

        with cf.ThreadPoolExecutor(paralelo) as ex:
            for ibge, est, regs, erro in ex.map(tarefa, [x for x in pend if x[0] in muns]):
                if erro:
                    resta.append(f"{ibge}/{est}: {erro}")
                    continue
                for nome, lista in (regs or {}).items():
                    novos[est].setdefault(nome, []).extend(limpar(r) if isinstance(r, dict) else r for r in lista)
        for est, listas in novos.items():
            alvo = DESTINO / parcela / est / f"{uf}.json.gz"
            d = json.loads(gzip.decompress(alvo.read_bytes())) if alvo.exists() else {"parcela": parcela, "uf": uf, "listas": {}}
            for nome, lista in listas.items():
                d["listas"].setdefault(nome, []).extend(lista)
            gravar(alvo, d)
        gravar(alvo_f, resta)
        print(f"{parcela} UF {uf}: repescados {len(pend) - len(resta)} de {len(pend)}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sonda", action="store_true")
    ap.add_argument("--municipio", default="355030")
    ap.add_argument("--parcela", default="202503")
    ap.add_argument("--uf", default="")
    ap.add_argument("--paralelo", type=int, default=4)
    ap.add_argument("--forcar", action="store_true")
    ap.add_argument("--repescar", action="store_true")
    a = ap.parse_args()
    if a.sonda:
        sonda_varios(a.parcela, a.municipio)
    elif a.repescar:
        repescar(a.parcela, a.uf.split(",") if a.uf else UFS, a.paralelo)
    else:
        baixar(a.parcela, a.uf.split(",") if a.uf else UFS, a.paralelo, a.forcar)


if __name__ == "__main__":
    sys.exit(main())
