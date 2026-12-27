# Market Data Streaming Pipeline

Pipeline de données sur **Databricks** (PySpark, Delta Lake, Auto Loader, Workflows) qui collecte
des transactions de marché crypto en quasi temps réel (flux public Binance) et les transforme
selon une architecture médaillon (bronze, silver, gold).

Le projet est centré sur l'ingénierie de données : ingestion incrémentale, idempotence,
contrôles de qualité automatisés, orchestration. Les indicateurs calculés sont volontairement simples.

**Source :** flux WebSocket public de Binance (données de marché, sans clé d'API).
**Paires suivies :** BTC/USDT, ETH/USDT, BNB/USDT, BTC/EUR.

Projet technique à but pédagogique : il ne constitue pas un conseil d'investissement.

## Architecture

```
WebSocket Binance (transactions)
      |
      v
Collecteur : un fichier JSON toutes les 30 s dans un Volume
      |
      v
BRONZE  bronze_trades    : messages bruts, ingérés avec Auto Loader
      |
      v
SILVER  silver_trades    : typage, montant, dédoublonnage, MERGE incrémental
      |
      v
GOLD    gold_kpi_minute  : agrégats par paire et par minute
```

## Orchestration (Databricks Workflow)
Le job `market_pipeline` enchaîne cinq tâches, chacune dépendant de la précédente :

```
collecte → bronze → silver → gold → controles
```

- Le collecteur est paramétré (durée, paires, secondes par fichier) et se reconnecte
  automatiquement si la connexion tombe. Il échoue s'il n'a rien collecté.
- Une tâche qui échoue arrête la suite : si les contrôles de qualité échouent, le job est en erreur.
- Le job a été exécuté 23 fois avec un déclenchement horaire, puis le planning a été retiré
  pour préserver le quota de calcul de la Free Edition.

!ajouetr image[Exécution du Workflow](docs/job_run.png)

## Contenu du dépôt
| Notebook | Rôle |
|---|---|
| `00_test_connexion` | Test du flux, création du schéma et du Volume, contrôle des données collectées |
| `01_collecteur_trades` | Collecte des transactions via WebSocket, écriture par fichiers, reconnexion automatique |
| `02_bronze_trades` | Ingestion incrémentale avec Auto Loader |
| `03_silver_trades` | Nettoyage, typage et MERGE incrémental |
| `04_gold_kpi` | Agrégats par minute (transactions, volume, VWAP, bougie) |
| `05_quality_checks` | Six contrôles de qualité, résultats historisés |
| `06_maintenance_delta` | Mesure du nombre de fichiers et `OPTIMIZE` des tables Delta |

## Choix techniques
- **Collecte par fichiers :** le collecteur dépose des fichiers dans un Volume et Auto Loader les
  découvre ensuite. Cela évite de dépendre d'un stream permanent sur Databricks Free Edition et isole
  la source : seul le collecteur dépend de Binance.
- **Mode `availableNow` :** chaque exécution traite les nouveaux fichiers puis s'arrête.
- **Bronze brute :** les messages sont conservés tels quels (texte JSON), avec le fichier d'origine
  et l'heure d'ingestion, pour pouvoir tout rejouer.
- **Silver idempotente :** `MERGE` sur la clé paire + numéro de transaction (le numéro n'est unique
  que par paire). Relancer le traitement ne crée pas de doublons.
- **Types décimaux :** prix et quantités en `DECIMAL`, pour éviter les erreurs d'arrondi des flottants.
- **Gold recalculée en entier** à chaque exécution, pour éviter des minutes partielles.
  Évolution possible : ne recalculer que les minutes concernées.
- **Indicateurs simples :** nombre de transactions, volume, montant échangé, VWAP (prix moyen pondéré
  par les volumes) et bougie par minute (ouverture, plus haut, plus bas, clôture).

## Contrôles de qualité
Le notebook `05_quality_checks` exécute six règles : bronze = Volume, taux de rejet silver,
doublons, valeurs vides, prix et quantités positifs, gold = silver. Chaque exécution est historisée
dans la table `quality_checks`, et le notebook s'arrête en erreur si une règle est violée, ce qui fait
échouer la tâche du Workflow.

Exemple : après une collecte non ingérée, `bronze_egale_volume` échoue (174 899 / 179 025),
puis repasse à OK après ingestion.

!ajouter image(docs/test_quality_check.png)
!ajouter image(docs/historique_quality_check.png)

## Résultats vérifiés
- **Ingestion incrémentale :** 18 008 lignes en bronze, inchangées après une relance à vide,
  puis 21 275 après une collecte de 3 267 messages (seuls les nouveaux fichiers sont traités).
- **Workflow :** 23 exécutions planifiées. Au 26 décembre 2026 : 606 463 transactions en bronze
  et en silver (aucune ligne perdue), 1 164 lignes en gold.
- **Contrôles :** 28 exécutions du notebook de contrôles, dont 1 échec provoqué volontairement
  pour valider la détection (collecte non ingérée).
- **Maintenance Delta :** `OPTIMIZE` fait passer `bronze_trades` de 11 à 1 fichier et `silver_trades`
  de 4 à 1, sans changement de taille. Le gain observé est modeste : les tables étaient déjà peu
  fragmentées. Aucun temps de requête n'a été mesuré.

## Reproduire le projet
1. Créer un compte Databricks Free Edition.
2. Importer le dépôt dans un Git folder.
3. Exécuter les cellules de création du schéma et du Volume dans `00_test_connexion`.
4. Créer un job avec les cinq tâches de l'orchestration (notebooks 01 à 05) et le lancer.

## Limites connues
- Binance cesse ses services en France le 31 décembre 2026 (agrément MiCA). Le projet n'utilise que
  les flux publics, sans compte, mais leur accessibilité depuis la France après cette date n'est pas
  garantie. La collecte est isolée dans un composant remplaçable.
- La Free Edition impose des quotas de calcul : le planning horaire a été arrêté après 23 exécutions.
- Les collectes sont séparées par des périodes sans données : la gold présente des trous.
  La première et la dernière minute de chaque collecte sont incomplètes.
- La paire BTC/EUR est nettement moins active que les paires en USDT.
- Le Volume contient un grand nombre de petits fichiers JSON (un toutes les 30 secondes) :
  `OPTIMIZE` ne s'applique qu'aux tables Delta, pas à ces fichiers bruts.
- Les données brutes ne sont pas publiées dans ce dépôt.

## Avancement
- [x] Étape 1 : cadrage, test de connexion
- [x] Étape 2 : collecte et ingestion bronze
- [x] Étape 3 : silver et gold
- [x] Étape 4 : orchestration (Workflow), contrôles de qualité, maintenance Delta
- [ ] Étape 5 : tests Python, tableau de bord, déploiement automatisé
