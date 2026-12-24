"""Étape 2 : un Parquet propre par fichier mensuel (types, heure de Paris, doublons)."""

import csv
import hashlib
import json
from pathlib import Path

import duckdb

from . import config

COLONNES = {
    "debut_session_timestamp": "TIMESTAMP",
    "fin_session_timestamp": "TIMESTAMP",
    "duree_min": "DOUBLE",
    "energie_delivree_Wh": "DOUBLE",
    "succes_session": "BOOLEAN",
    "id_domaine_subvention": "VARCHAR",
    "nom_domaine_subvention": "VARCHAR",
    "insee_code_departement": "VARCHAR",
    "insee_nom_departement": "VARCHAR",
    "insee_code_region": "VARCHAR",
    "insee_nom_region": "VARCHAR",
}


def connexion() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    tmp = config.DATA_DIR / "tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET memory_limit='{config.MEMOIRE_DUCKDB}'")
    con.execute(f"SET temp_directory='{tmp.as_posix()}'")
    con.execute("SET preserve_insertion_order=false")
    return con


def cas(colonne: str, niveaux: list[tuple], operateur: str) -> str:
    """Expression SQL qui range une valeur dans une liste de niveaux."""
    quand = " ".join(f"WHEN {colonne} {operateur} {b} THEN {i}" for i, _, b in niveaux[:-1])
    return f"(CASE {quand} ELSE {niveaux[-1][0]} END)::TINYINT"


def dans_periodes(usage: str, instant: str, periodes: list[tuple]) -> str:
    """Condition SQL : la ligne appartient à l'une des périodes (code usage, début, fin exclue)."""
    ids = {code: i for i, code, _ in config.USAGES}
    tests = [f"({usage} = {ids[u]} AND {instant} >= DATE '{a}' AND {instant} < DATE '{b}')"
             for u, a, b in periodes]
    return f"({' OR '.join(tests)})" if tests else "FALSE"


def nettoyer_fichier(con: duckdb.DuckDBPyConnection, source: Path, cible: Path) -> dict:
    """Nettoie un mois et renvoie ses indicateurs de qualité."""
    with open(source, encoding="utf-8", newline="") as f:
        entete = next(csv.reader(f))
    if entete != list(COLONNES):
        raise ValueError(f"{source.name} : colonnes inattendues {entete}")

    types = ", ".join(f"'{c}': '{t}'" for c, t in COLONNES.items())
    usages = " ".join(f"WHEN '{code}' THEN {i}" for i, code, _ in config.USAGES)
    paris = "timezone('Europe/Paris', timezone('UTC', {}))"
    utc = "timezone('UTC', timezone('Europe/Paris', {}))"
    local = dans_periodes("usage_id", "debut", config.PERIODES_HEURE_PARIS)

    # Tout est ramené en UTC avant de calculer les durées, sinon elles seraient fausses
    # d'une heure aux changements d'heure.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE lignes AS
        WITH brutes AS (
            SELECT *, (CASE id_domaine_subvention {usages} END)::TINYINT AS usage_id,
                   date_trunc('second', debut_session_timestamp) AS debut,
                   date_trunc('second', fin_session_timestamp) AS fin
            FROM read_csv('{source.as_posix()}', header=true, columns={{{types}}})
        ), fuseau AS (
            SELECT *, coalesce({local}, FALSE) AS en_heure_paris FROM brutes
        )
        SELECT CASE WHEN en_heure_paris THEN {utc.format('debut')} ELSE debut END AS debut_utc,
               CASE WHEN en_heure_paris THEN {utc.format('fin')} ELSE fin END AS fin_utc,
               duree_min, energie_delivree_Wh AS energie_wh, succes_session AS succes,
               usage_id, id_domaine_subvention AS usage_source,
               coalesce(insee_code_departement, 'ND') AS code_departement,
               coalesce(insee_nom_departement, 'Non renseigné') AS departement,
               coalesce(insee_code_region, 'ND') AS code_region,
               coalesce(insee_nom_region, 'Non renseigné') AS region
        FROM fuseau
    """)
    inconnus = con.execute(
        "SELECT DISTINCT usage_source FROM lignes WHERE usage_id IS NULL").fetchall()
    if inconnus:
        raise ValueError(f"{source.name} : usages inconnus {inconnus}, à ajouter dans config.USAGES")
    nuls = con.execute("""
        SELECT count(*) FROM lignes WHERE debut_utc IS NULL OR fin_utc IS NULL
          OR energie_wh IS NULL OR succes IS NULL""").fetchone()[0]
    if nuls:
        raise ValueError(f"{source.name} : {nuls} lignes avec une valeur obligatoire vide")

    cle = "debut_utc, fin_utc, energie_wh, succes, usage_id, code_departement"
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE propres AS
        WITH rangees AS (
            SELECT *, row_number() OVER w AS rang,
                   duree_min - first_value(duree_min) OVER w AS ecart_duree
            FROM lignes WINDOW w AS (PARTITION BY {cle} ORDER BY duree_min)
        ), uniques AS (
            SELECT *, greatest(epoch(fin_utc - debut_utc), 0)::BIGINT AS duree_s
            FROM rangees
            WHERE rang = 1 OR ecart_duree > {config.TOLERANCE_DOUBLON_MIN}
        ), mesures AS (
            SELECT *, CASE WHEN duree_s > 0 THEN energie_wh * 3.6 / duree_s ELSE 0 END AS kw
            FROM uniques
        )
        SELECT debut_utc, fin_utc, {paris.format('debut_utc')} AS debut_paris,
               duree_s, energie_wh, kw, succes, usage_id,
               code_departement, departement, code_region, region,
               {cas('kw', config.GAMMES, '<=')} AS gamme_id,
               {cas('duree_s / 60.0', config.CLASSES_DUREE, '<')} AS classe_duree_id
        FROM mesures
    """)

    cible.parent.mkdir(parents=True, exist_ok=True)
    partiel = cible.with_suffix(".partiel")
    con.execute(f"COPY propres TO '{partiel.as_posix()}' (FORMAT parquet, COMPRESSION zstd)")

    lignes, energie = con.execute("SELECT count(*), sum(energie_wh) FROM lignes").fetchone()
    q = con.execute(f"""
        SELECT count(*), sum(energie_wh), count(*) FILTER (duree_s = 0),
               count(*) FILTER (duree_s < 300), count(*) FILTER (duree_s > 86400),
               count(*) FILTER (energie_wh <= 0),
               count(*) FILTER (kw > {config.PUISSANCE_SUSPECTE_KW}),
               count(*) FILTER (code_departement = 'ND')
        FROM propres""").fetchone()
    partiel.replace(cible)
    return {
        "mois_fichier": source.stem,
        "lignes_source": lignes,
        "doublons_retires": lignes - q[0],
        "lignes_gardees": q[0],
        "energie_source_mwh": round(energie / 1e6, 3),
        "energie_doublons_mwh": round((energie - q[1]) / 1e6, 3),
        "duree_nulle_ou_negative": q[2],
        "moins_de_5_min": q[3],
        "plus_de_24_h": q[4],
        "energie_nulle_ou_negative": q[5],
        f"puissance_sup_{config.PUISSANCE_SUSPECTE_KW}_kw": q[6],
        "sans_departement": q[7],
    }


def signature(source: Path) -> dict:
    """Change si le CSV, le code du nettoyage ou les paramètres changent."""
    code = hashlib.sha1()
    for nom in ("nettoyage.py", "config.py"):
        code.update((Path(__file__).parent / nom).read_bytes())
    etat = source.stat()
    return {"taille": etat.st_size, "date": etat.st_mtime_ns, "code": code.hexdigest()}


def nettoyer() -> list[dict]:
    """Nettoie les mois nouveaux ou modifiés et renvoie le rapport qualité complet."""
    brut = config.DATA_DIR / "brut"
    propre = config.DATA_DIR / "propre"
    sources = sorted(brut.glob("????-??.csv"))
    if not sources:
        raise FileNotFoundError(f"Aucun CSV dans {brut}. Lancer d'abord la collecte.")
    con = connexion()
    rapport, traites = [], 0
    for source in sources:
        cible, suivi = propre / f"{source.stem}.parquet", propre / f"{source.stem}.json"
        sig = signature(source)
        if cible.exists() and suivi.exists():
            ancien = json.loads(suivi.read_text(encoding="utf-8"))
            if ancien["signature"] == sig:
                rapport.append(ancien["qualite"])
                continue
        qualite = nettoyer_fichier(con, source, cible)
        suivi.write_text(json.dumps({"signature": sig, "qualite": qualite}), encoding="utf-8")
        rapport.append(qualite)
        traites += 1
    for orphelin in propre.glob("*.parquet"):
        if not (brut / f"{orphelin.stem}.csv").exists():
            orphelin.unlink()
    print(f"Nettoyage : {len(sources)} mois, {traites} (re)traité(s).")
    return rapport
