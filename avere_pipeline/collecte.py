"""Étape 1 : télécharge les CSV mensuels nouveaux ou modifiés depuis data.gouv.fr."""

import hashlib
import re
import time
from pathlib import Path

import requests

from . import config

MOTIF = re.compile(r"^sessions-pdc-subventionnes-(\d{4}-\d{2})-prod\.csv$")


def choisir_ressources(ressources: list[dict], premier_mois: str) -> dict[str, dict]:
    """Garde une ressource par mois : la plus récente si un mois est publié deux fois."""
    par_mois: dict[str, dict] = {}
    for r in ressources:
        m = MOTIF.match(r["title"])
        if not m or m.group(1) < premier_mois:
            continue
        mois = m.group(1)
        if mois not in par_mois or r["last_modified"] > par_mois[mois]["last_modified"]:
            par_mois[mois] = r
    return dict(sorted(par_mois.items()))


def verifier_continuite(mois: list[str]) -> None:
    """Un mois absent fausserait les moyennes sans se voir : on s'arrête."""
    if not mois:
        raise RuntimeError("Aucun fichier mensuel trouvé.")
    a, m = map(int, mois[0].split("-"))
    attendus = []
    while f"{a}-{m:02d}" <= mois[-1]:
        attendus.append(f"{a}-{m:02d}")
        a, m = (a + 1, 1) if m == 12 else (a, m + 1)
    manquants = sorted(set(attendus) - set(mois))
    if manquants:
        raise RuntimeError(f"Mois manquants : {', '.join(manquants)}")


def sha1(chemin: Path) -> str:
    with open(chemin, "rb") as f:
        return hashlib.file_digest(f, "sha1").hexdigest()


def telecharger(url: str, cible: Path, taille: int, empreinte: str, essais: int = 6) -> None:
    """Télécharge avec reprise, vérifie l'empreinte SHA-1, puis renomme."""
    partiel = cible.with_suffix(".partiel")
    partiel.unlink(missing_ok=True)
    for essai in range(essais):
        deja = partiel.stat().st_size if partiel.exists() else 0
        try:
            entetes = {"Range": f"bytes={deja}-"} if deja else {}
            with requests.get(url, headers=entetes, stream=True, timeout=60) as r:
                r.raise_for_status()
                with open(partiel, "ab" if r.status_code == 206 else "wb") as f:
                    for bloc in r.iter_content(1 << 20):
                        f.write(bloc)
        except requests.RequestException as e:
            print(f"    coupure ({type(e).__name__}), reprise...")
        if partiel.exists() and partiel.stat().st_size >= taille:
            if sha1(partiel) == empreinte:
                partiel.replace(cible)
                return
            print("    empreinte incorrecte, nouveau téléchargement...")
            partiel.unlink()
        time.sleep(2**essai)
    raise RuntimeError(f"Téléchargement impossible : {url}")


def collecter() -> None:
    brut = config.DATA_DIR / "brut"
    brut.mkdir(parents=True, exist_ok=True)
    reponse = requests.get(config.DATASET_API, timeout=60)
    reponse.raise_for_status()
    choix = choisir_ressources(reponse.json()["resources"], config.PREMIER_MOIS)
    verifier_continuite(list(choix))

    nouveaux = 0
    for mois, r in choix.items():
        cible = brut / f"{mois}.csv"
        empreinte = r["checksum"]["value"]
        if cible.exists() and cible.stat().st_size == r["filesize"] and sha1(cible) == empreinte:
            continue
        print(f"  {mois} : {r['filesize'] / 1e6:.0f} Mo")
        telecharger(r["url"], cible, r["filesize"], empreinte)
        nouveaux += 1
    print(f"Collecte : {len(choix)} mois ({list(choix)[-1]} inclus), {nouveaux} téléchargé(s).")
