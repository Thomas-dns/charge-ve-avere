# Recharge de véhicules électriques : pipeline de données Avere

Prépare pour Power BI les sessions de recharge publiées en open data par
l'Avere-France : [Sessions de charges Advenir et Ademe](https://www.data.gouv.fr/datasets/sessions-de-charges-advenir-et-ademe-departements)
(Licence Ouverte 2.0, un CSV par mois).

Les données ne couvrent que les bornes financées par Advenir ou l'Ademe, pas toute
la recharge en France.

## Utilisation

Python 3.11 ou plus, environ 10 Go de disque libre et 8 Go de mémoire.

```
pip install -r requirements.txt
python -m avere_pipeline            # tout : collecte puis tables
python -m avere_pipeline collecte   # télécharge les mois nouveaux ou modifiés
python -m avere_pipeline tables     # reconstruit les tables sans télécharger
```

Relancer la commande chaque mois suffit : seuls les fichiers nouveaux ou modifiés
sont téléchargés et nettoyés. Les tables finales sont toujours reconstruites en
entier, car un fichier contient des sessions débutées les mois précédents.

Les données vont dans `data/` (non versionné). Variables d'environnement :
`AVERE_DATA_DIR` change ce dossier, `AVERE_MEMOIRE` la mémoire maximale (`8GB`).
Les autres réglages (pas de temps, gammes, classes de durée) sont dans
`avere_pipeline/config.py`.

## Étapes

1. **Collecte** (`collecte.py`) : télécharge les CSV et vérifie leur empreinte SHA-1.
   Si un mois est publié deux fois, garde le plus récent. S'arrête si un mois manque.
2. **Nettoyage** (`nettoyage.py`) : types, heure de Paris, doublons, gammes.
3. **Tables** (`tables.py`) : construit, contrôle puis publie dans `data/sortie/`.

## Tables produites

| Fichier | Une ligne par | Mesures |
|---|---|---|
| `fait_puissance.parquet` | `date_id`, `creneau_id` (15 min), `usage_id`, `code_departement`, `gamme_id` | `energie_kwh`, `sessions_en_cours` |
| `fait_sessions.parquet` | `date_id`, `creneau_debut_id` (heure de début), `usage_id`, `code_departement`, `gamme_id`, `succes`, `classe_duree_id` | `nb_sessions`, `energie_kwh`, `duree_min` |

Dimensions en CSV : `dim_date`, `dim_creneau`, `dim_usage`, `dim_departement`,
`dim_gamme`, `dim_classe_duree`. Chacune se relie aux deux tables de faits, sauf
`dim_classe_duree` (sessions seulement).

- Puissance moyenne d'un créneau (kW) = `energie_kwh / 0,25`.
- Pour une moyenne par jour, diviser par le nombre de lignes de `dim_date`, pas par
  le nombre de jours présents dans la table de faits.
- `sessions_en_cours` ne s'additionne pas d'un créneau à l'autre.
- `heure_fiable` est faux quand le fuseau horaire de la source est incertain (voir plus bas).
- `creneau_debut_id` est le premier créneau de l'heure : l'analyser par `heure`.

## Règles de calcul

- **Heures** : la source est en UTC (les horaires se décalent d'une heure à chaque
  changement d'heure) et tout est converti en heure de Paris, outre-mer compris. Au passage
  à l'heure d'hiver, les créneaux de 2 h à 3 h cumulent deux heures.
- **Exception, résidentiel collectif** : d'après ses horaires, il est déjà en heure de Paris
  jusqu'au 30 août 2025. La pipeline ne le décale donc pas d'octobre 2024 à août 2025. De mai
  2023 à septembre 2024, les deux fuseaux sont mélangés : les lignes ont `heure_fiable` = faux
  et sont à exclure des vues par heure. Pour annuler la correction, vider
  `PERIODES_HEURE_PARIS` dans `config.py` et relancer `python -m avere_pipeline tables`.
- **Doublons** : lignes de même début, fin (à la seconde), énergie, succès, usage et
  département, dont la durée diffère d'une minute au plus.
- **Puissance** : l'énergie est répartie uniformément sur la durée de branchement. La
  source ne donne pas la puissance réelle, qui est plus élevée si le véhicule reste
  branché après la charge. La gamme repose sur cette même moyenne.
- **`fait_puissance`** : sessions réussies de 24 h au plus. `fait_sessions` les contient toutes.
- **Fin de période** : les sessions encore en cours à la fin du dernier mois ne sont
  publiées que le mois suivant, donc les derniers jours sont légèrement sous-estimés.
- **Rupture de juillet 2026** : des bornes, surtout rapides et ouvertes au public,
  disparaissent de la source à partir du 1er juillet 2026. La baisse des volumes n'est pas
  une tendance d'usage.
- **Département vide** : code `ND`, « Non renseigné ».

## Contrôles

Avant publication, le nombre de sessions, l'énergie et la durée sont comparés à la
source. En cas d'écart, la commande échoue et l'ancienne sortie reste en place.
Résultats dans `controles.csv`, qualité de chaque fichier dans `rapport_qualite.csv`.

## Tests

```
pip install -r requirements-dev.txt
python -m pytest
```
