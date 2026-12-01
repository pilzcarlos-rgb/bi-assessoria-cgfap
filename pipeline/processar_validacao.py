"""
Aplica aos relatórios detalhados de validação (bases/validacao) o método do documento
"Diagnóstico das Suspensões de Repasse na APS — parcelas de 2025" (CGFAP/SAPS) e
compara o resultado com os números do documento.

Método (seções 1.2 a 1.5 do documento):
- unidade de contagem: unidade-competência (equipe ou agente em uma parcela);
- eSB: uma linha por equipe e parcela; paga se algum vínculo for pago;
- eMulti: só equipes homologadas; a P09 não entra;
- cada não paga recebe uma única causa: a primeira da ordem da estratégia que ela cumpre;
  sem coluna que explique, "Z. Sem causa exposta";
- suspensão proporcional (eSF, eAP) é contada à parte e entra no valor como fração perdida;
- valor = unidades-mês perdidas x valor mensal de referência (vínculo e qualidade em "bom").

Uso: python pipeline/processar_validacao.py
Saída: dados/validacao/*.json e dados/validacao/conferencia.md
"""
import collections
import glob
import gzip
import json
import re
import statistics
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
BASES = RAIZ / "bases" / "validacao"
PAGAMENTO = RAIZ / "bases" / "pagamento"
SAIDA = RAIZ / "dados" / "validacao"
PARCELAS = [f"2025{m:02d}" for m in range(1, 13)]
MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
REGIAO = {"1": "Norte", "2": "Nordeste", "3": "Sudeste", "4": "Sul", "5": "Centro-Oeste"}
UF_SIGLA = {"11": "RO", "12": "AC", "13": "AM", "14": "RR", "15": "PA", "16": "AP", "17": "TO", "21": "MA", "22": "PI",
            "23": "CE", "24": "RN", "25": "PB", "26": "PE", "27": "AL", "28": "SE", "29": "BA", "31": "MG", "32": "ES",
            "33": "RJ", "35": "SP", "41": "PR", "42": "SC", "43": "RS", "50": "MS", "51": "MT", "52": "GO", "53": "DF"}

# ---------------------------------------------------------------- valores de referência (seção 1.5)
# eSF e eAP: fixo do estrato do IED + vínculo "bom" + qualidade "bom" (Port. 3.493/2024)
VALOR_ESF = {1: 30000, 2: 28000, 3: 26000, 4: 24000}
VALOR_EAP = {"30H": {1: 16800, 2: 15600, 3: 14400, 4: 13200}, "20H": {1: 11700, 2: 10900, 3: 10100, 4: 9300}}
ESB40_CUSTEIO = {"1": 4014, "2": 7064}          # Port. 1.924/2023; +50% quilombola/assentamento
ESB40_QUALIDADE_BOM = None                       # calibrado com o pagamento de P01-P04 (todos em "bom")
ESBCH = {"20H": 2007, "30H": 3010}
EMULTI = {"ampliada": 42750, "complementar": 28500, "estrategica": 14250}
ACS = 3036


def S(v):
    return str(v or "").strip().upper()


def suspenso(v):
    return S(v) in ("SUSPENSO", "SUSPENSA", "SIM", "S")


def pct(composicao):
    m = re.match(r"(\d+)%", S(composicao))
    return int(m.group(1)) / 100 if m else None


# ---------------------------------------------------------------- regras por estratégia
# (código, rótulo, natureza S/R, predicado)
CAUSAS = {
    "esf": [
        ("A", "Órgão de controle", "S", lambda r: suspenso(r.get("stSuspensaoOrgControle"))),
        ("B", "Ausência de envio de produção ao Sisab (3 competências)", "S", lambda r: suspenso(r.get("stSuspensaoProducao"))),
        ("C", "Duplicidade de profissional (2 competências)", "S", lambda r: suspenso(r.get("stSuspensaoDuplicidadeEsf"))),
        ("D", "Ausência de cadastro ativo da equipe no SCNES", "S", lambda r: S(r.get("stEquipeAtiva")) == "INATIVA"),
        ("E", "Equipe mínima ausente (3 categorias, ou médico e enfermeiro)", "S",
         lambda r: S(r.get("composicao")) in ("INVÁLIDA", "0%") or suspenso(r.get("stSuspensaoComposicaoProprc"))),
        ("F", "Unidade (CNES) inválida", "R", lambda r: S(r.get("stUnidadeValida")) not in ("ATIVO", "VÁLIDO")),
        ("G", "Tipo de equipe inválido", "R", lambda r: S(r.get("stTipoEquipe")) == "INVÁLIDO"),
    ],
    "eap": [
        ("A", "Órgão de controle", "S", lambda r: suspenso(r.get("stSuspensaoOrgControle"))),
        ("B", "Ausência de envio de produção ao Sisab (3 competências)", "S", lambda r: suspenso(r.get("stSuspensaoProducao"))),
        ("D", "Ausência de cadastro ativo da equipe no SCNES", "S", lambda r: S(r.get("stEquipeAtiva")) == "INATIVA"),
        ("E", "Ausência de profissional da equipe mínima (aplicada como total)", "S",
         lambda r: S(r.get("composicao")) in ("50%", "INVÁLIDA", "0%") or suspenso(r.get("stSuspensaoComposicaoProprc"))),
        ("F", "Unidade (CNES) inválida", "R", lambda r: S(r.get("stUnidadeValida")) not in ("ATIVO", "VÁLIDO")),
        ("J", "Modalidade inválida", "R", lambda r: S(r.get("modalidade")) not in ("20H", "30H")),
        ("I", "Equipe inválida (tipo de equipe)", "R", lambda r: S(r.get("stTipoEquipeValido")) == "INVÁLIDO"),
    ],
    "esb40": [
        ("A", "Órgão de controle", "S", lambda r: suspenso(r.get("stSuspensaoOrgaoControle"))),
        ("B", "Duplicidade de profissional na eSB", "S", lambda r: suspenso(r.get("stSuspensaoDuplicidadeEsb"))),
        ("C", "Ausência de envio de produção ao Sisab (3 competências)", "S", lambda r: suspenso(r.get("stSuspensaoProducao"))),
        ("D", "Equipe incompleta (sem CD ou sem ASB/TSB)", "S", lambda r: suspenso(r.get("stSuspensaoEquipeIncompleta"))),
        ("B2", "Duplicidade de profissional na eSF vinculada (só na base pública)", "S", lambda r: suspenso(r.get("stSuspensaoDuplicidadeEsf"))),
        ("D2", "Profissional acima da carga horária (só na base pública)", "S", lambda r: suspenso(r.get("stPossuiProfAcimacargahora"))),
        ("K", "eSB inativa no SCNES", "R", lambda r: S(r.get("stEsbAtiva")) == "INATIVA"),
        ("L", "Unidade (CNES) inválida", "R", lambda r: S(r.get("stUnidadeValida")) not in ("ATIVO", "VÁLIDO")),
        ("M", "Vínculo eSB x eSF/eAP inválido, sem submotivo exposto", "R", lambda r: suspenso(r.get("stVinculoValido"))),
    ],
    "esbchdif": [
        ("A", "Órgão de controle", "S", lambda r: suspenso(r.get("stSuspensaoOrgaoControle"))),
        ("C", "Ausência de envio de produção ao Sisab (3 competências)", "S", lambda r: suspenso(r.get("stSuspensaoProducao"))),
        ("B2", "Duplicidade de profissional na eSF vinculada (só na base pública)", "S", lambda r: suspenso(r.get("stSuspensaoDuplicidadeEsf"))),
        ("L", "Carga horária da eSB fora de 20h/30h", "R", lambda r: suspenso(r.get("stCargaHorariaEsbValida"))),
        ("Lu", "Unidade (CNES) inválida", "R", lambda r: S(r.get("stUnidadeValida")) not in ("ATIVO", "VÁLIDO")),
        ("V", "Vínculo eSB x eSF/eAP inválido, sem submotivo exposto", "R", lambda r: suspenso(r.get("stVinculoValido"))),
    ],
    "emulti": [
        ("A", "Órgão de controle", "S", lambda r: suspenso(r.get("stSuspensaoOrgControle"))),
        ("C", "Ausência de envio de produção ao Sisab (3 competências)", "S", lambda r: suspenso(r.get("stSuspensaoProducao"))),
        ("D", "Carga horária abaixo do mínimo da modalidade (300/200/100 h)", "S", lambda r: suspenso(r.get("stSuspensaoCargaHoraria"))),
        ("F", "Subtipo de equipe não validado", "S", lambda r: suspenso(r.get("stSuspensaoSubtipoEquipe"))),
        ("H", "Múltiplo vínculo profissional", "S", lambda r: suspenso(r.get("stSuspensaoMultiploVinculo"))),
        ("O", "Composição, tipo de equipe ou tipo de unidade não elegíveis", "S",
         lambda r: any(suspenso(r.get(c)) for c in ("stSuspensaoComposicao", "stSuspensaoTipoEquipe", "stSuspensaoTipoUnidade"))),
        ("K", "Equipe ou estabelecimento inativo", "R",
         lambda r: S(r.get("stSuspensaoEquipeInativa")) == "INATIVA" or S(r.get("stSuspensaoEstabInativo")) == "INATIVA"),
    ],
    "acs": [
        ("A", "Órgão de controle", "S", lambda r: suspenso(r.get("stSuspensaoOrgaoControle"))),
        ("B", "eSF/eAP de referência inválida", "S",
         lambda r: S(r.get("stComposicaoEquipeValida")) == "INVÁLIDA" or S(r.get("stEquipeAtiva")) == "INATIVA"
         or S(r.get("stTipoEquipeValida")) == "INVÁLIDO" or suspenso(r.get("stEsfSuspensaDuplicidade"))),
        ("C", "Ausência de produção por 6 competências", "S", lambda r: suspenso(r.get("stEnvioProducao"))),
        ("E", "Duplicidade do próprio ACS", "S", lambda r: suspenso(r.get("stDuplicidadeProfissional"))),
        ("G", "Profissional inválido na validação (carga horária, unidade)", "R",
         lambda r: S(r.get("stCargaHorariaValida")) == "INVÁLIDO" or S(r.get("stTipoUnidadeValida")) == "INVÁLIDO"
         or S(r.get("stUnidadeAtiva")) == "INVÁLIDO"),
        ("H", "Não classificado para pagamento (acima do credenciado)", "R", lambda r: "ACIMA DO CREDENCIADO" in S(r.get("stPagamento"))),
    ],
}
NOMES = {"esf": "eSF", "eap": "eAP", "esb40": "eSB 40h", "esbchdif": "eSB CH dif.", "emulti": "eMulti", "acs": "ACS"}


def pago(est, r):
    st = S(r.get("stPagamento"))
    return st.startswith("VÁLIDO") or st == "PAGO"


def proporcional(est, r):
    """Fração perdida quando a equipe é paga com valor reduzido (eSF, eAP)."""
    if est not in ("esf", "eap") or "PROPORCIONAL" not in S(r.get("stPagamento")):
        return 0.0
    p = pct(r.get("composicao"))
    return round(1 - p, 2) if p is not None and p < 1 else (0.5 if est == "eap" else 0.0)


# ---------------------------------------------------------------- leitura
def ler(est, parcela):
    regs = []
    for f in sorted(glob.glob(str(BASES / parcela / est / "*.json.gz"))):
        d = json.loads(gzip.decompress(Path(f).read_bytes()))
        lista = "validacoesProfissionais" if est == "acs" else "validacoesEquipes"
        regs.extend(d["listas"].get(lista) or [])
    return regs


def ufs_baixadas(parcela, est):
    return sorted(Path(f).name[:2] for f in glob.glob(str(BASES / parcela / est / "*.json.gz")))


def pagamento_municipios():
    """Estrato do IED, modalidades de eMulti e valores pagos por município e parcela (planilhão)."""
    out = {}
    for f in glob.glob(str(PAGAMENTO / "*" / "*.json.gz")):
        d = json.loads(gzip.decompress(Path(f).read_bytes()))
        for p in (d or {}).get("pagamentos") or []:
            out[(str(p["nuParcela"]), str(p["coMunicipioIbge"]))] = p
    return out


def estrato(pg, ibge):
    for (parc, mun), p in pg.items():
        if mun == ibge:
            m = re.search(r"(\d)", str(p.get("dsFaixaIndiceEquidadeEsfEap") or ""))
            if m:
                return int(m.group(1))
    return None


# ---------------------------------------------------------------- processamento
def unidades(est, parcela):
    """Uma linha por unidade-competência, já deduplicada (eSB) e filtrada (eMulti)."""
    regs = ler(est, parcela)
    if est == "esb40":
        por = collections.defaultdict(list)
        for r in regs:
            por[(r.get("coMunicipioIbge"), r.get("coEquipeEsb"))].append(r)
        saida = []
        for vincs in por.values():
            pagos = [r for r in vincs if pago(est, r)]
            saida.append(pagos[0] if pagos else vincs[0])
        return saida
    if est == "esbchdif":
        por = collections.defaultdict(list)
        for r in regs:
            por[(r.get("coMunicipioIbge"), r.get("coEquipeEsb"))].append(r)
        return [next((r for r in v if pago(est, r)), v[0]) for v in por.values()]
    if est == "emulti":
        if parcela == "202509":
            return []
        return [r for r in regs if S(r.get("portariaHomologacao")) not in ("", "-", "NONE")]
    return regs


def classificar(est, r):
    if pago(est, r):
        return None
    for cod, _, nat, f in CAUSAS[est]:
        try:
            if f(r):
                return cod, nat
        except Exception:  # noqa: BLE001
            continue
    return "Z", "R"


def valor_ref(est, r, ctx):
    ibge = str(r.get("coMunicipioIbge"))
    e = ctx["estrato"].get(ibge) or 4
    if est == "esf":
        return VALOR_ESF[e]
    if est == "eap":
        mod = S(r.get("modalidade"))
        if mod not in ("20H", "30H"):
            mod = ctx["modalidade_eap"].get((ibge, r.get("coEquipe")), "20H")
        return VALOR_EAP[mod][e]
    if est == "esb40":
        base = ESB40_CUSTEIO.get(S(r.get("modalidade")), ESB40_CUSTEIO["1"])
        if S(r.get("modalidadeQuilombolaAssentados")) not in ("", "-", "NÃO", "NONE"):
            base *= 1.5
        return base + (ctx["esb40_qualidade"] or 0)
    if est == "esbchdif":
        mod = S(r.get("modalidade"))
        if mod not in ESBCH:
            mod = ctx["modalidade_esbch"].get((ibge, r.get("coEquipeEsb")), "20H")
        return ESBCH[mod]
    if est == "emulti":
        return ctx["emulti_mun"].get(ibge, EMULTI["complementar"])
    return ACS


def contexto(pg):
    ctx = {"estrato": {}, "modalidade_eap": {}, "modalidade_esbch": {}, "emulti_mun": {}, "esb40_qualidade": None}
    for (parc, mun), p in pg.items():
        m = re.search(r"(\d)", str(p.get("dsFaixaIndiceEquidadeEsfEap") or ""))
        if m:
            ctx["estrato"][mun] = int(m.group(1))
    # eMulti: valor médio do município pelas modalidades pagas no ano
    soma = collections.defaultdict(lambda: [0, 0])
    for (parc, mun), p in pg.items():
        for campo, mod in (("qtEmultiPagamentoAmpliada", "ampliada"), ("qtEmultiPagamentoComplementar", "complementar"),
                           ("qtEmultiPagamentoEstrategica", "estrategica")):
            q = p.get(campo) or 0
            soma[mun][0] += q * EMULTI[mod]
            soma[mun][1] += q
    ctx["emulti_mun"] = {m: v[0] / v[1] for m, v in soma.items() if v[1]}
    # eSB 40h: qualidade "bom" por equipe paga, nas parcelas de jan a abr (todas em "bom", art. 3º)
    q = [p["vlPagamentoEsb40hQualidade"] / (p.get("qtSbPagamentoModalidadeI", 0) + p.get("qtSbPagamentoModalidadeII", 0))
         for (parc, mun), p in pg.items() if parc <= "202504" and p.get("vlPagamentoEsb40hQualidade")
         and (p.get("qtSbPagamentoModalidadeI", 0) + p.get("qtSbPagamentoModalidadeII", 0))]
    ctx["esb40_qualidade"] = round(statistics.median(q), 2) if q else None
    return ctx


def processar():
    pg = pagamento_municipios()
    ctx = contexto(pg)
    # modalidade recuperada da mesma equipe em outra parcela (seção 1.5)
    for parcela in PARCELAS:
        for r in ler("eap", parcela):
            if S(r.get("modalidade")) in ("20H", "30H"):
                ctx["modalidade_eap"].setdefault((str(r.get("coMunicipioIbge")), r.get("coEquipe")), S(r.get("modalidade")))
        for r in ler("esbchdif", parcela):
            if S(r.get("modalidade")) in ESBCH:
                ctx["modalidade_esbch"].setdefault((str(r.get("coMunicipioIbge")), r.get("coEquipeEsb")), S(r.get("modalidade")))

    res = {}
    for est in CAUSAS:
        t = {"universo": 0, "pagas_integral": 0, "proporcionais": 0, "nao_pagas_S": 0, "nao_pagas_R": 0,
             "rs_S": 0.0, "rs_P": 0.0, "rs_R": 0.0, "unidades_mes_perdidas": 0.0,
             "causas": collections.defaultdict(lambda: {"n": 0, "rs": 0.0}),
             "mes": {p: collections.Counter() for p in PARCELAS},
             "uf": collections.defaultdict(lambda: collections.Counter()),
             "mun_rs": collections.Counter(), "mun_rs_S": collections.Counter(), "municipios": set(),
             "mun_nao_paga": set(), "mun_perda": set(), "distintas": set(), "distintas_susp": set(),
             "ufs_por_parcela": {}}
        for parcela in PARCELAS:
            t["ufs_por_parcela"][parcela] = ufs_baixadas(parcela, est)
            for r in unidades(est, parcela):
                ibge = str(r.get("coMunicipioIbge"))
                uf = ibge[:2]
                chave = (ibge, r.get("coEquipe") or r.get("coEquipeEsb") or r.get("chave_coCns") or id(r))
                v = valor_ref(est, r, ctx)
                t["universo"] += 1
                t["municipios"].add(ibge)
                t["distintas"].add(chave)
                t["mes"][parcela]["total"] += 1
                t["uf"][uf]["total"] += 1
                c = classificar(est, r)
                if c is None:
                    frac = proporcional(est, r)
                    if frac:
                        t["proporcionais"] += 1
                        t["rs_P"] += frac * v
                        t["unidades_mes_perdidas"] += frac
                        t["causas"]["P"]["n"] += 1
                        t["causas"]["P"]["rs"] += frac * v
                        t["mes"][parcela]["P"] += 1
                        t["uf"][uf]["P"] += 1
                        t["uf"][uf]["rs_S"] += frac * v
                        t["mun_rs"][ibge] += frac * v
                        t["mun_rs_S"][ibge] += frac * v
                        t["mun_perda"].add(ibge)
                        t["distintas_susp"].add(chave)
                    else:
                        t["pagas_integral"] += 1
                    continue
                cod, nat = c
                t[f"nao_pagas_{nat}"] += 1
                t[f"rs_{nat}"] += v
                t["unidades_mes_perdidas"] += 1
                t["causas"][cod]["n"] += 1
                t["causas"][cod]["rs"] += v
                t["mes"][parcela][nat] += 1
                t["uf"][uf][nat] += 1
                t["uf"][uf][f"rs_{nat}"] += v
                t["uf"][uf][f"c_{cod}"] += 1
                t["mun_rs"][ibge] += v
                if nat == "S":
                    t["mun_rs_S"][ibge] += v
                    t["distintas_susp"].add(chave)
                t["mun_nao_paga"].add(ibge)
                t["mun_perda"].add(ibge)
        res[est] = t
    return res, ctx


# ---------------------------------------------------------------- números do documento (para conferir)
DOC = {
    # estratégia: universo, não pagas, proporcionais, R$ mi (S, P, R, total), municípios com a estratégia
    "esf": dict(universo=655396, nao_pagas=5832, prop=24361, rs_S=144.2, rs_P=279.2, rs_R=2.4, rs=425.8, mun=5545, mun_nao_paga=811, mun_perda=2031),
    "eap": dict(universo=72071, nao_pagas=5839, prop=83, rs_S=59.4, rs_P=0.5, rs_R=10.1, rs=70.0, mun=1158, mun_nao_paga=343, mun_perda=345),
    "esb40": dict(universo=465564, nao_pagas=79876, prop=0, rs_S=269.0, rs_P=0, rs_R=204.3, rs=473.3, mun=5396, mun_nao_paga=3171, mun_perda=3171),
    "esbchdif": dict(universo=44766, nao_pagas=13335, prop=0, rs_S=2.8, rs_P=0, rs_R=25.6, rs=28.4, mun=879, mun_nao_paga=521, mun_perda=521),
    "emulti": dict(universo=60124, nao_pagas=6648, prop=0, rs_S=151.6, rs_P=0, rs_R=0.2, rs=151.8, mun=4244, mun_nao_paga=2140, mun_perda=2140),
    "acs": dict(universo=3641960, nao_pagas=295855, prop=0, rs_S=400.9, rs_P=0, rs_R=497.3, rs=898.2, mun=5561, mun_nao_paga=4898, mun_perda=4898),
}
DOC_SUSP_MES = {  # unidades com suspensão por mês (N), seção 2.2 (inclui proporcional em eSF/eAP)
    "esf": [2602, 2829, 2604, 2701, 2693, 2737, 2676, 2637, 2260, 2287, 2006, 2068],
    "eap": [455, 444, 488, 467, 418, 419, 392, 388, 437, 450, 396, 376],
    "esb40": [3670, 3941, 3763, 3988, 4016, 4007, 3945, 3918, 3704, 3656, 3451, 3475],
    "esbchdif": [95, 110, 114, 122, 120, 117, 111, 138, 128, 119, 99, 88],
    "emulti": [1607, 355, 385, 425, 652, 682, 372, 348, None, 733, 762, 319],
    "acs": [8002, 8150, 7943, 8051, 8067, 7913, 35941, 7613, 7203, 6911, 13080, 13184],
}


def fmt(n, casas=0):
    if n is None:
        return "—"
    s = f"{n:,.{casas}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def dif(nosso, doc):
    if not doc:
        return "—"
    return f"{(nosso - doc) / doc * 100:+.1f}%".replace(".", ",")


def escrever(res, ctx):
    SAIDA.mkdir(parents=True, exist_ok=True)
    completo = all(len(t["ufs_por_parcela"].get(p, [])) == 27 for t in res.values() for p in PARCELAS
                   if not (p == "202509" and t is res.get("emulti")))
    linhas = ["# Conferência com o documento da CGFAP (parcelas de 2025)", ""]
    if not completo:
        linhas += ["**Base incompleta.** O download ainda não cobre todas as UF e parcelas; as diferenças abaixo "
                   "refletem também o que falta baixar.", ""]
        cob = {NOMES[e]: {p[-2:]: len(t["ufs_por_parcela"][p]) for p in PARCELAS} for e, t in res.items()}
        linhas += ["UF baixadas por parcela: " + json.dumps(cob, ensure_ascii=False), ""]
    linhas += [f"Valor de qualidade \"bom\" da eSB 40h calibrado no pagamento de jan-abr: R$ {fmt(ctx['esb40_qualidade'], 2)}", ""]
    linhas += ["## Resultado por estratégia", "",
               "| Estratégia | Unid.-comp. (nosso / doc) | Não pagas (nosso / doc) | Proporcionais (nosso / doc) | R$ mi (nosso / doc) | Dif. R$ |",
               "|---|---|---|---|---|---|"]
    tot = collections.Counter()
    for est, t in res.items():
        d = DOC[est]
        np_ = t["nao_pagas_S"] + t["nao_pagas_R"]
        rs = (t["rs_S"] + t["rs_P"] + t["rs_R"]) / 1e6
        tot["rs"] += rs
        linhas.append(f"| {NOMES[est]} | {fmt(t['universo'])} / {fmt(d['universo'])} ({dif(t['universo'], d['universo'])}) | "
                      f"{fmt(np_)} / {fmt(d['nao_pagas'])} ({dif(np_, d['nao_pagas'])}) | {fmt(t['proporcionais'])} / {fmt(d['prop'])} | "
                      f"{fmt(rs, 1)} / {fmt(d['rs'], 1)} | {dif(rs, d['rs'])} |")
    linhas += [f"| Total | | | | {fmt(tot['rs'], 1)} / 2.047,5 | {dif(tot['rs'], 2047.5)} |", ""]
    linhas += ["## Valor por natureza (R$ mi, nosso / documento)", "", "| Estratégia | Suspensão | Proporcional | Requisito |", "|---|---|---|---|"]
    for est, t in res.items():
        d = DOC[est]
        linhas.append(f"| {NOMES[est]} | {fmt(t['rs_S'] / 1e6, 1)} / {fmt(d['rs_S'], 1)} | {fmt(t['rs_P'] / 1e6, 1)} / {fmt(d['rs_P'], 1)} | "
                      f"{fmt(t['rs_R'] / 1e6, 1)} / {fmt(d['rs_R'], 1)} |")
    linhas += ["", "## Municípios (nosso / documento)", "", "| Estratégia | Com a estratégia | Com unidade não paga | Com alguma perda |", "|---|---|---|---|"]
    for est, t in res.items():
        d = DOC[est]
        linhas.append(f"| {NOMES[est]} | {fmt(len(t['municipios']))} / {fmt(d['mun'])} | {fmt(len(t['mun_nao_paga']))} / {fmt(d['mun_nao_paga'])} | "
                      f"{fmt(len(t['mun_perda']))} / {fmt(d['mun_perda'])} |")
    linhas += ["", "## Unidades com suspensão por mês (nosso / documento)", "",
               "| Estratégia | " + " | ".join(MESES) + " |", "|---|" + "---|" * 12]
    for est, t in res.items():
        cel = []
        for i, p in enumerate(PARCELAS):
            n = t["mes"][p]["S"] + t["mes"][p]["P"]
            cel.append(f"{fmt(n)} / {fmt(DOC_SUSP_MES[est][i])}")
        linhas.append(f"| {NOMES[est]} | " + " | ".join(cel) + " |")
    linhas += ["", "## Causas (N e R$ mi)", ""]
    for est, t in res.items():
        linhas += [f"### {NOMES[est]}", "", "| Causa | Natureza | N | R$ mi |", "|---|---|---|---|"]
        rot = {c: (l, n) for c, l, n, _ in CAUSAS[est]}
        rot.update({"P": ("Suspensão proporcional (equipe apta, valor reduzido)", "P"), "Z": ("Sem causa exposta na base pública", "R")})
        for cod in [c for c, *_ in CAUSAS[est]] + ["Z", "P"]:
            if cod in t["causas"]:
                l, n = rot[cod]
                linhas.append(f"| {cod}. {l} | {n} | {fmt(t['causas'][cod]['n'])} | {fmt(t['causas'][cod]['rs'] / 1e6, 1)} |")
        linhas.append("")
    (SAIDA / "conferencia.md").write_text("\n".join(linhas), encoding="utf-8")

    # dados para o painel
    saida = {}
    for est, t in res.items():
        saida[est] = {
            "universo": t["universo"], "pagas_integral": t["pagas_integral"], "proporcionais": t["proporcionais"],
            "nao_pagas_suspensao": t["nao_pagas_S"], "nao_pagas_requisito": t["nao_pagas_R"],
            "rs_suspensao": round(t["rs_S"]), "rs_proporcional": round(t["rs_P"]), "rs_requisito": round(t["rs_R"]),
            "unidades_mes_perdidas": round(t["unidades_mes_perdidas"], 2),
            "unidades_distintas": len(t["distintas"]), "distintas_com_suspensao": len(t["distintas_susp"]),
            "municipios": len(t["municipios"]), "municipios_nao_paga": len(t["mun_nao_paga"]), "municipios_perda": len(t["mun_perda"]),
            "causas": {k: {"n": v["n"], "rs": round(v["rs"])} for k, v in t["causas"].items()},
            "mes": {p: dict(c) for p, c in t["mes"].items()},
            "uf": {UF_SIGLA.get(k, k): {kk: round(vv) for kk, vv in c.items()} for k, c in t["uf"].items()},
            "municipio_rs": {k: round(v) for k, v in t["mun_rs"].items()},
            "municipio_rs_suspensao": {k: round(v) for k, v in t["mun_rs_S"].items()},
            "ufs_por_parcela": t["ufs_por_parcela"],
        }
    (SAIDA / "diagnostico_2025.json").write_text(json.dumps(saida, ensure_ascii=False), encoding="utf-8")
    print((SAIDA / "conferencia.md").read_text(encoding="utf-8")[:6000])


if __name__ == "__main__":
    escrever(*processar())
