import csv

import duckdb
import pytest

from avere_pipeline import collecte, config, nettoyage, tables

DEP = ["69", "Rhône", "84", "Auvergne-Rhône-Alpes"]


def ligne(debut, fin, duree, wh, succes="True", usage="en_pri", dep=DEP):
    return [debut, fin, duree, wh, succes, usage, "libellé", *dep]


@pytest.fixture
def lancer(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "PREMIER_MOIS", "2026-03")

    def _lancer(lignes, mois="2026-03"):
        brut = tmp_path / "brut"
        brut.mkdir(exist_ok=True)
        with open(brut / f"{mois}.csv", "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(nettoyage.COLONNES)
            w.writerows(lignes)
        rapport = nettoyage.nettoyer()
        tables.construire(rapport)
        return rapport, lambda sql: duckdb.sql(
            sql.replace("FS", f"'{tmp_path}/sortie/fait_sessions.parquet'")
               .replace("FP", f"'{tmp_path}/sortie/fait_puissance.parquet'")).fetchall()

    return _lancer


def test_puissance_repartie_au_prorata_et_en_heure_de_paris(lancer):
    # 10 kWh en 1 h = 10 kW. 08:05 UTC = 09:05 à Paris (hiver).
    _, q = lancer([ligne("2026-03-02 08:05:00.000", "2026-03-02 09:05:00.000", 60, 10000)])
    lignes = q("SELECT creneau_id, energie_kwh::DOUBLE, sessions_en_cours FROM FP ORDER BY 1")
    assert [l[0] for l in lignes] == [36, 37, 38, 39, 40]
    assert [l[1] for l in lignes] == pytest.approx([1.67, 2.5, 2.5, 2.5, 0.83])
    assert {l[2] for l in lignes} == {1}
    assert q("SELECT date_id, creneau_debut_id, nb_sessions, duree_min, gamme_id FROM FS") == [
        (20260302, 36, 1, 60, 2)]


def test_heure_d_ete(lancer):
    _, q = lancer([ligne("2026-03-30 08:00:00.000", "2026-03-30 08:15:00.000", 15, 1000)])
    assert q("SELECT creneau_id FROM FP") == [(40,)]


def test_residentiel_deja_en_heure_de_paris_n_est_pas_decale(lancer, monkeypatch):
    monkeypatch.setattr(config, "PERIODES_HEURE_PARIS", [("re_co", "2026-03-01", "2026-03-10")])
    monkeypatch.setattr(config, "PERIODES_HEURE_INCERTAINE", [("re_co", "2026-03-20", "2026-04-01")])
    h = ("08:00:00.000", "08:15:00.000", 15, 1000)
    s = lambda jour, usage: ligne(f"2026-03-{jour} {h[0]}", f"2026-03-{jour} {h[1]}", *h[2:], usage=usage)
    _, q = lancer([s("02", "re_co"), s("02", "en_pri"), s("12", "re_co"), s("22", "re_co")])
    assert q("SELECT date_id, usage_id, creneau_id, heure_fiable FROM FP ORDER BY ALL") == [
        (20260302, 2, 36, True), (20260302, 4, 32, True),   # 08:00 UTC = 09:00, ou 08:00 inchangé
        (20260312, 4, 36, True), (20260322, 4, 36, False)]


def test_apres_minuit_l_energie_va_au_bon_jour(lancer):
    _, q = lancer([ligne("2026-03-02 22:00:00.000", "2026-03-03 00:00:00.000", 120, 8000)])
    assert q("SELECT date_id, sum(energie_kwh)::DOUBLE FROM FP GROUP BY 1 ORDER BY 1") == [
        (20260302, 4.0), (20260303, 4.0)]


def test_doublons_duree_a_une_minute_pres(lancer):
    d, f = "2026-03-02 08:00:00.000", "2026-03-02 09:00:00.000"
    rapport, q = lancer([
        ligne(d, f, 60.00, 5000),
        ligne(d, "2026-03-02 09:00:00.120", 60.48, 5000),  # doublon : 0,48 min d'écart
        ligne(d, f, 75.00, 5000),                          # gardée : plus d'une minute
        ligne(d, f, 60.00, 5001),                          # gardée : autre énergie
        ligne(d, f, 60.00, 5000, usage="coll"),            # gardée : autre usage
    ])
    assert rapport[0]["doublons_retires"] == 1
    assert q("SELECT sum(nb_sessions) FROM FS") == [(4,)]


def test_echecs_et_sessions_longues_absents_de_la_puissance(lancer):
    _, q = lancer([
        ligne("2026-03-02 08:00:00.000", "2026-03-02 08:01:00.000", 1, 0, succes="False"),
        ligne("2026-03-02 08:00:00.000", "2026-03-04 08:00:00.000", 2880, 9000),
        ligne("2026-03-02 08:00:00.000", "2026-03-02 09:00:00.000", 60, 5000),
    ])
    assert q("SELECT sum(nb_sessions) FROM FS") == [(3,)]
    assert q("SELECT sum(energie_kwh)::DOUBLE FROM FP") == [(5.0,)]


def test_departement_vide_garde_la_session(lancer):
    rapport, q = lancer([
        ligne("2026-03-02 08:00:00.000", "2026-03-02 09:00:00.000", 60, 5000, dep=["", "", "", ""])])
    assert rapport[0]["sans_departement"] == 1
    assert q("SELECT code_departement, nb_sessions FROM FS") == [("ND", 1)]


def test_usage_inconnu_arrete_la_pipeline(lancer):
    with pytest.raises(ValueError, match="usages inconnus"):
        lancer([ligne("2026-03-02 08:00:00.000", "2026-03-02 09:00:00.000", 60, 1, usage="nouveau")])


def test_controle_en_echec_ne_publie_rien(lancer, monkeypatch, tmp_path):
    vrai = tables._fait_puissance
    monkeypatch.setattr(tables, "_fait_puissance", lambda *a: vrai(*a) + 5)
    with pytest.raises(tables.ControleEchoue):
        lancer([ligne("2026-03-02 08:00:00.000", "2026-03-02 09:00:00.000", 60, 9000)])
    assert not (tmp_path / "sortie").exists()


def test_mois_publie_deux_fois_garde_le_plus_recent():
    r = [{"title": "sessions-pdc-subventionnes-2026-03-prod.csv", "last_modified": d, "id": d}
         for d in ("2026-04-22", "2026-04-02")]
    assert collecte.choisir_ressources(r, "2021-01")["2026-03"]["id"] == "2026-04-22"


def test_mois_manquant_signale():
    with pytest.raises(RuntimeError, match="2026-01"):
        collecte.verifier_continuite(["2025-12", "2026-02"])
