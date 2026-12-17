# market-data-streaming-pipeline
Pipeline de données sur **Databricks** (PySpark, Delta Lake, Auto Loader) qui collecte des
transactions de marché crypto, flux public Binance en quasi temps réel et les transforme selon une architecture médaillon
(bronze, silver, gold).

Le projet est centré sur l'ingénierie de données : ingestion incrémentale, idempotence,
contrôles de qualité, orchestration. Les indicateurs calculés sont volontairement simples.

**Source :** flux WebSocket public de Binance (données de marché, sans clé d'API).
**Paires suivies :** BTC/USDT, ETH/USDT, BNB/USDT, BTC/EUR.

Projet technique à but pédagogique : il ne constitue pas un conseil d'investissement.

## Indicateurs prévus (KPI)
- Nombre de transactions et volume échangé par minute
- VWAP (prix moyen pondéré par les volumes)
- Volatilité sur fenêtre glissante
- ...

## Architecture

```
WebSocket Binance (transactions)
      |
      v
Collecteur : fichiers JSON dans un Volume (un fichier toutes les 30 s)
      |
      v
BRONZE : messages bruts (Delta), ingérés avec Auto Loader
      |
      v
SILVER : typage, dédoublonnage (paire + id de transaction)
      |
      v
GOLD : agrégats par minute et par paire
      |
      v
Tableau de bord Databricks SQL

Orchestration : Databricks Workflow
```

## Contenu du dépôt
| Notebook | Rôle |
|---|---|
| `00_test_connexion` | Test du flux, création du schéma et du Volume, contrôle des données collectées |
| `01_collecteur_trades` | Collecte des transactions via WebSocket, écriture par fichiers |
| `02_bronze_trades` | Ingestion incrémentale avec Auto Loader et contrôles de la bronze |
| `03_silver_trades` | Nettoyage, typage et MERGE incrémental |
| `04_gold_kpi` | Agrégats par minute (transactions, volume, VWAP, bougie) |

## Choix techniques
- **Collecte par fichiers :** le collecteur dépose des fichiers dans un Volume et Auto Loader
  les découvre ensuite. Cela évite de dépendre d'un stream permanent sur Databricks Free Edition
  et isole la source : seul le collecteur dépend de Binance.
- **Mode `availableNow` :** chaque exécution traite les nouveaux fichiers puis s'arrête.
- **Bronze brute :** les messages sont conservés tels quels (texte JSON), avec le fichier d'origine
  et l'heure d'ingestion, pour pouvoir tout rejouer.
- **Silver idempotente :** `MERGE` sur la clé paire + numéro de transaction (le numéro n'est unique
  que par paire). Relancer le traitement ne crée pas de doublons.
- **Types décimaux :** prix et quantités en `DECIMAL`, pour éviter les erreurs d'arrondi des flottants.
- **Gold recalculée en entier** à chaque exécution, pour éviter des minutes partielles.
  Évolution possible : ne recalculer que les minutes concernées.

  ## Contrôles de qualité
Le notebook `05_quality_checks` exécute six règles (bronze = Volume, taux de rejet silver,
doublons, valeurs vides, prix et quantités positifs, gold = silver). Chaque exécution est
historisée dans la table `quality_checks`, et le notebook s'arrête en erreur si une règle
est violée, ce qui fait échouer une tâche de Workflow.

Exemple : après une collecte non ingérée, `bronze_egale_volume` échoue (174 899 / 179 025),
puis repasse à OK après ingestion.

## Résultats vérifiés
- **Ingestion incrémentale :** 18 008 lignes en bronze, inchangées après une relance à vide,
  puis 21 275 après une collecte de 3 267 messages (seuls les nouveaux fichiers sont traités).
- **Volume actuel :** environ 175 000 transactions (bronze = silver, 0 doublon).
- **Contrôles réalisés :** autant de lignes en bronze que dans le Volume, aucun message vide ou
  illisible, un seul type d'événement, aucune valeur nulle après typage, aucun doublon en silver,
  aucune transaction perdue entre silver et gold.

## Collecte des données
- **Méthode :** un notebook (`01_collecteur_trades`) se connecte au flux WebSocket public de Binance
  et écrit un fichier JSON toutes les 30 secondes dans un Volume Databricks.
- **Fréquence :** une collecte manuelle de 30 minutes par jour, pour constituer un historique.
  Elle sera remplacée par un Databricks Workflow planifié à l'étape 4.
- **Pourquoi un historique :** les indicateurs comme la volatilité sur fenêtre glissante ou la
  détection de variations brutales demandent plusieurs heures de données, réparties sur plusieurs jours.
- Les données brutes ne sont pas publiées dans ce dépôt.

## Limites connues
- Binance cesse ses services en France fin 2026 (agrément MiCA). Le projet n'utilise que les flux
  publics, sans compte, mais leur accessibilité depuis la France après cette date n'est pas garantie.
  La collecte est isolée dans un composant remplaçable.
- Les collectes sont séparées par des périodes sans données : la gold présente des trous.
  La première et la dernière minute de chaque collecte sont incomplètes.
- La paire BTC/EUR est nettement moins active que les paires en USDT.
- Une connexion WebSocket est coupée au bout de 24 heures maximum.

## Avancement
- [x] Etape 1 : cadrage, test de connexion
- [x] Etape 2 : collecte et ingestion bronze
- [x] Etape 3 : silver et gold
- [ ] Etape 4 : orchestration (Workflow), contrôles de qualité automatisés, maintenance Delta
- [ ] Etape 5 : tableau de bord et finalisation
