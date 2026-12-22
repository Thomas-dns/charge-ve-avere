"""Ligne de commande : python -m avere_pipeline [tout|collecte|tables]"""

import argparse
import time

from .collecte import collecter
from .nettoyage import nettoyer
from .tables import construire


def main() -> None:
    p = argparse.ArgumentParser(prog="avere_pipeline", description=__doc__)
    p.add_argument("etape", nargs="?", default="tout", choices=["tout", "collecte", "tables"])
    etape = p.parse_args().etape
    t0 = time.time()
    if etape in ("tout", "collecte"):
        collecter()
    if etape in ("tout", "tables"):
        construire(nettoyer())
    print(f"Terminé en {time.time() - t0:.0f} s.")


if __name__ == "__main__":
    main()
