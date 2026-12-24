"""Paramètres de la pipeline."""

import os
from pathlib import Path

DATASET_API = (
    "https://www.data.gouv.fr/api/1/datasets/"
    "sessions-de-charges-advenir-et-ademe-departements/"
)

# Premier mois traité (AAAA-MM). Les fichiers sont rangés par mois de FIN de session.
PREMIER_MOIS = "2021-01"

# Pas de temps de fait_puissance, en minutes. Doit diviser 60.
PAS_MINUTES = 15

# Au-delà, une session est exclue de fait_puissance (elle reste dans fait_sessions).
DUREE_MAX_PUISSANCE_S = 24 * 3600

# Deux lignes identiques ne sont des doublons que si leur durée diffère d'au plus :
TOLERANCE_DOUBLON_MIN = 1.0

# (id, libellé, borne haute incluse en kW). Puissance moyenne = énergie / durée.
GAMMES = [
    (1, "Lente (4 kW ou moins)", 4),
    (2, "Intermédiaire (4 à 20 kW)", 20),
    (3, "Rapide (plus de 20 kW)", None),
]

# (id, libellé, borne haute exclue en minutes)
CLASSES_DUREE = [
    (0, "Moins de 5 min", 5),
    (1, "5 à 30 min", 30),
    (2, "30 min à 1 h", 60),
    (3, "1 à 2 h", 120),
    (4, "2 à 4 h", 240),
    (5, "4 à 8 h", 480),
    (6, "8 à 24 h", 1440),
    (7, "24 h ou plus", None),
]

# (id, code source, libellé). Un code inconnu arrête la pipeline.
USAGES = [
    (1, "en_opu", "Entreprise, ouvert au public"),
    (2, "en_pri", "Entreprise, privé"),
    (3, "coll", "Collectivité"),
    (4, "re_co", "Résidentiel collectif"),
    (5, "po_lo", "Poids lourds"),
]

# La source est en UTC, sauf ces périodes déjà en heure de Paris.
# (code source de l'usage, premier jour inclus, dernier jour exclu, dates de la source)
# Pour annuler la correction : vider la liste et relancer « python -m avere_pipeline tables ».
PERIODES_HEURE_PARIS = [
    ("re_co", "2024-10-01", "2025-08-31"),
]

# Périodes où UTC et heure de Paris sont mélangés sans moyen de les distinguer :
# aucune correction, mais heure_fiable = faux dans les tables de faits.
PERIODES_HEURE_INCERTAINE = [
    ("re_co", "2023-05-01", "2024-10-01"),
]

# Seuil de signalement dans le rapport qualité (aucune ligne n'est retirée).
PUISSANCE_SUSPECTE_KW = 400

# Écart relatif d'énergie toléré entre la source et les tables de faits.
TOLERANCE_ENERGIE = 1e-4

DATA_DIR = Path(os.environ.get("AVERE_DATA_DIR", "data"))
MEMOIRE_DUCKDB = os.environ.get("AVERE_MEMOIRE", "8GB")
