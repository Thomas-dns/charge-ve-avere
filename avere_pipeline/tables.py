"""Étape 3 : tables de faits et dimensions pour Power BI, publiées après contrôle."""

import csv
import shutil
from datetime import date, timedelta
from pathlib import Path

from . import config
from .nettoyage import connexion, dans_periodes

JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
MOIS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août",
        "septembre", "octobre", "novembre", "décembre"]


class ControleEchoue(RuntimeError):
    """Les tables ne correspondent pas à la source : rien n'est publié."""


def fin_de_mois(mois: str) -> date:
    a, m = map(int, mois.split("-"))
    return date(a + m // 12, m % 12 + 1, 1) - timedelta(days=1)


def construire(rapport: list[dict]) -> None:
    con = connexion()
    pas = config.PAS_MINUTES
    if 60 % pas:
        raise ValueError("PAS_MINUTES doit diviser 60")
    debut = date.fromisoformat(f"{config.PREMIER_MOIS}-01")
    fin = fin_de_mois(max(r["mois_fichier"] for r in rapport))

    essai = config.DATA_DIR / "tmp" / "sortie"
    shutil.rmtree(essai, ignore_errors=True)
    (essai / "parts").mkdir(parents=True)
    propre = (config.DATA_DIR / "propre" / "*.parquet").as_posix()
    con.execute(f"CREATE VIEW toutes AS SELECT * FROM read_parquet('{propre}')")
    # Périmètre : sessions débutées dans la période, en date de Paris.
    con.execute(f"""CREATE VIEW sessions AS SELECT * FROM toutes
        WHERE debut_paris::DATE BETWEEN DATE '{debut}' AND DATE '{fin}'""")

    _fait_sessions(con, essai, pas)
    apres_fin = _fait_puissance(con, essai, pas, debut, fin)
    _dimensions(con, essai, pas, debut, fin)
    controles = _controler(con, essai, rapport, apres_fin)
    shutil.rmtree(essai / "parts")

    _ecrire_csv(essai / "rapport_qualite.csv", list(rapport[0]), [r.values() for r in rapport])
    _ecrire_csv(essai / "controles.csv", ["controle", "source", "table", "ecart_relatif", "ok"], controles)
    for nom, src, tab, ecart, ok in controles:
        print(f"  [{'OK' if ok else 'ÉCHEC'}] {nom} : source {src:,.3f}, table {tab:,.3f}")
    if not all(c[4] for c in controles):
        raise ControleEchoue(f"Contrôles en échec, sortie non publiée. Voir {essai / 'controles.csv'}")

    sortie = config.DATA_DIR / "sortie"
    sortie.mkdir(parents=True, exist_ok=True)
    for f in essai.iterdir():
        f.replace(sortie / f.name)
    print(f"Tables publiées dans {sortie} (du {debut} au {fin}).")


def _fait_sessions(con, dossier: Path, pas: int) -> None:
    # creneau_debut_id = premier créneau de l'heure de début : la même dimension
    # créneau filtre ainsi les deux tables de faits.
    incertaine = dans_periodes("usage_id", "debut_paris::DATE", config.PERIODES_HEURE_INCERTAINE)
    con.execute(f"""
        COPY (
            SELECT strftime(debut_paris, '%Y%m%d')::INTEGER AS date_id,
                   (hour(debut_paris) * {60 // pas})::SMALLINT AS creneau_debut_id,
                   usage_id, code_departement, gamme_id, succes, classe_duree_id,
                   NOT {incertaine} AS heure_fiable,
                   count(*)::INTEGER AS nb_sessions,
                   round(sum(energie_wh) / 1000, 2)::DECIMAL(12, 2) AS energie_kwh,
                   round(sum(duree_s) / 60)::BIGINT AS duree_min
            FROM sessions GROUP BY ALL
            ORDER BY usage_id, code_departement, date_id, creneau_debut_id
        ) TO '{(dossier / 'fait_sessions.parquet').as_posix()}' (FORMAT parquet, COMPRESSION zstd)
    """)


def _fait_puissance(con, dossier: Path, pas: int, debut: date, fin: date) -> float:
    """Répartit l'énergie de chaque session sur ses créneaux, au prorata des secondes.

    Traitement trimestre par trimestre pour limiter la mémoire, puis fusion.
    Renvoie l'énergie (kWh) livrée après la fin de période, non publiée.
    """
    ms = pas * 60
    pc = [(a, t) for a in range(debut.year, fin.year + 1) for t in range(1, 5)]
    for a, t in pc:
        con.execute(f"""
            COPY (
                WITH s AS (
                    SELECT epoch(debut_utc)::BIGINT AS d, epoch(fin_utc)::BIGINT AS f,
                           energie_wh, duree_s, usage_id, code_departement, gamme_id
                    FROM sessions
                    WHERE succes AND duree_s BETWEEN 1 AND {config.DUREE_MAX_PUISSANCE_S}
                      AND year(debut_paris) = {a} AND quarter(debut_paris) = {t}
                ), c AS (
                    SELECT *, unnest(range(d // {ms} * {ms}, f, {ms})) AS c0 FROM s
                )
                SELECT c0, usage_id, code_departement, gamme_id,
                       sum(energie_wh / 1000 * (least(f, c0 + {ms}) - greatest(d, c0)) / duree_s) AS kwh,
                       count(*) AS n
                FROM c GROUP BY ALL
            ) TO '{(dossier / 'parts' / f'{a}-{t}.parquet').as_posix()}' (FORMAT parquet)
        """)
    # Heure de Paris après agrégation : bien moins de conversions.
    con.execute(f"""
        CREATE VIEW creneaux AS
        WITH u AS (SELECT DISTINCT c0 FROM read_parquet('{(dossier / 'parts' / '*.parquet').as_posix()}')),
        h AS (SELECT c0, timezone('Europe/Paris', to_timestamp(c0)) AS paris FROM u)
        SELECT p.*, h.paris FROM read_parquet('{(dossier / 'parts' / '*.parquet').as_posix()}') p
        JOIN h USING (c0)
    """)
    incertaine = dans_periodes("usage_id", "paris::DATE", config.PERIODES_HEURE_INCERTAINE)
    con.execute(f"""
        COPY (
            SELECT strftime(paris, '%Y%m%d')::INTEGER AS date_id,
                   ((hour(paris) * 60 + minute(paris)) // {pas})::SMALLINT AS creneau_id,
                   usage_id, code_departement, gamme_id,
                   NOT {incertaine} AS heure_fiable,
                   round(sum(kwh), 2)::DECIMAL(12, 2) AS energie_kwh,
                   sum(n)::INTEGER AS sessions_en_cours
            FROM creneaux WHERE paris::DATE <= DATE '{fin}'
            GROUP BY ALL
            ORDER BY usage_id, gamme_id, code_departement, date_id, creneau_id
        ) TO '{(dossier / 'fait_puissance.parquet').as_posix()}' (FORMAT parquet, COMPRESSION zstd)
    """)
    return con.execute(
        f"SELECT coalesce(sum(kwh), 0) FROM creneaux WHERE paris::DATE > DATE '{fin}'").fetchone()[0]


def _dimensions(con, dossier: Path, pas: int, debut: date, fin: date) -> None:
    jours = [debut + timedelta(days=i) for i in range((fin - debut).days + 1)]
    _ecrire_csv(
        dossier / "dim_date.csv",
        ["date_id", "date", "annee", "mois_num", "mois", "annee_mois", "jour_semaine_num",
         "jour_semaine", "type_jour"],
        [(j.strftime("%Y%m%d"), j.isoformat(), j.year, j.month, MOIS[j.month - 1], j.strftime("%Y-%m"),
          j.isoweekday(), JOURS[j.weekday()], "Week-end" if j.weekday() > 4 else "Semaine") for j in jours],
    )
    _ecrire_csv(
        dossier / "dim_creneau.csv",
        ["creneau_id", "heure_debut", "heure"],
        [(i, f"{i * pas // 60:02d}:{i * pas % 60:02d}", i * pas // 60) for i in range(1440 // pas)],
    )
    _ecrire_csv(dossier / "dim_usage.csv", ["usage_id", "code_usage", "usage"], config.USAGES)
    _ecrire_csv(dossier / "dim_gamme.csv", ["gamme_id", "gamme"], [g[:2] for g in config.GAMMES])
    _ecrire_csv(dossier / "dim_classe_duree.csv", ["classe_duree_id", "classe_duree"],
                [c[:2] for c in config.CLASSES_DUREE])
    departements = con.execute("""
        SELECT code_departement, arg_max(departement, debut_utc), arg_max(code_region, debut_utc),
               arg_max(region, debut_utc)
        FROM sessions GROUP BY 1 ORDER BY 1""").fetchall()
    _ecrire_csv(dossier / "dim_departement.csv",
                ["code_departement", "departement", "code_region", "region"], departements)


def _controler(con, dossier: Path, rapport: list[dict], apres_fin: float) -> list[tuple]:
    """Compare les tables publiées aux CSV source."""
    fs, fp = ((dossier / f"{n}.parquet").as_posix() for n in ("fait_sessions", "fait_puissance"))
    n_source = sum(r["lignes_source"] - r["doublons_retires"] for r in rapport)
    e_source = sum(r["energie_source_mwh"] - r["energie_doublons_mwh"] for r in rapport) * 1000
    n_hors, e_hors, s_total = con.execute("""
        SELECT (SELECT count(*) FROM toutes) - count(*),
               ((SELECT sum(energie_wh) FROM toutes) - sum(energie_wh)) / 1000,
               sum(duree_s) / 60.0 FROM sessions""").fetchone()
    e_reussie = con.execute(f"""
        SELECT coalesce(sum(energie_wh), 0) / 1000 FROM sessions
        WHERE succes AND duree_s BETWEEN 1 AND {config.DUREE_MAX_PUISSANCE_S}""").fetchone()[0]
    n_fs, e_fs, d_fs = con.execute(
        f"SELECT sum(nb_sessions), sum(energie_kwh)::DOUBLE, sum(duree_min) FROM '{fs}'").fetchone()
    e_fp = con.execute(f"SELECT coalesce(sum(energie_kwh), 0)::DOUBLE FROM '{fp}'").fetchone()[0]

    def ligne(nom, source, table, tolerance):
        ecart = abs(table - source) / max(abs(source), 1)
        return (nom, float(source), float(table), ecart, ecart <= tolerance)

    tol = config.TOLERANCE_ENERGIE
    resultats = [
        ligne("Sessions, fait_sessions", n_source - n_hors, n_fs, 0),
        ligne("Énergie kWh, fait_sessions", e_source - e_hors, e_fs, tol),
        ligne("Durée min, fait_sessions", s_total, d_fs, 1e-3),
        ligne("Énergie kWh, fait_puissance", e_reussie - apres_fin, e_fp, tol),
    ]
    for table, cle in ((fs, "date_id, creneau_debut_id, usage_id, code_departement, gamme_id, succes, classe_duree_id"),
                       (fp, "date_id, creneau_id, usage_id, code_departement, gamme_id")):
        total, uniques = con.execute(
            f"SELECT sum(n), count(*) FROM (SELECT count(*) AS n FROM '{table}' GROUP BY {cle})").fetchone()
        resultats.append(ligne(f"Clé unique, {Path(table).stem}", total, uniques, 0))
    return resultats


def _ecrire_csv(chemin: Path, entete: list[str], lignes) -> None:
    # utf-8-sig : accents lus correctement par Excel et Power BI.
    with open(chemin, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(entete)
        w.writerows(lignes)
