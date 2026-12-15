# market-data-streaming-pipeline
Pipeline de streaming Databricks (Auto Loader, Delta) sur des transactions de marché crypto, flux public Binance

# Market Data Streaming Pipeline

Pipeline de données sur Databricks (PySpark, Delta Lake, Auto Loader) qui collecte
des transactions de marché en quasi temps réel et calcule des indicateurs par minute.

**Source :** flux WebSocket public de Binance (données de marché, sans clé d'API).
**Paires suivies :** BTC/USDT, ETH/USDT, BNB/USDT, BTC/EUR.

Projet technique à but pédagogique : il ne constitue pas un conseil d'investissement.

## Indicateurs prévus (KPI)
- Nombre de transactions et volume échangé par minute
- VWAP (prix moyen pondéré par les volumes)
- Volatilité sur fenêtre glissante
- Détection de variations brutales de prix
- Latence entre l'événement et son arrivée dans la table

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

## Choix techniques
- **Collecte par fichiers :** le collecteur écrit des fichiers dans un Volume, Auto Loader
  les découvre ensuite. Cela évite de dépendre d'un stream permanent sur Databricks Free Edition.
- **Mode `availableNow` :** chaque exécution traite les nouveaux fichiers puis s'arrête.
- **Bronze brute :** les messages sont conservés tels quels, pour pouvoir tout rejouer.
- **Clé de dédoublonnage :** paire + numéro de transaction (le numéro n'est unique que par paire).

## Limites connues
- Une connexion WebSocket Binance est coupée au bout de 24 heures maximum : le collecteur
  devra se reconnecter automatiquement.
- La paire BTC/EUR est peu active comparée aux paires en USDT.
- Les données brutes ne sont pas publiées dans ce dépôt.
- - Binance cesse ses services en France à la fin de 2026 (agrément MiCA). Le projet n'utilise
  que les flux publics de marché, sans compte, mais leur accessibilité depuis la France
  après cette date n'est pas garantie. La collecte est isolée dans un composant
  remplaçable (le reste du pipeline lit des fichiers dans un Volume).
- Les données brutes ne sont pas republiées ; seuls des agrégats sont présentés.

## Collecte des données
- **Méthode :** un notebook (`01_collecteur_trades`) se connecte au flux WebSocket public de Binance
  et écrit un fichier JSON toutes les 30 secondes dans un Volume Databricks.
- **Fréquence :** une collecte manuelle de 30 minutes par jour, pour constituer un historique.
  Elle sera remplacée par un Databricks Workflow planifié à la semaine 4.
- **Pourquoi un historique :** les indicateurs comme la volatilité sur fenêtre glissante ou la
  détection de variations brutales demandent plusieurs heures de données, réparties sur plusieurs jours.

## Avancement
- [x] Semaine 1 : cadrage, test de connexion
- [x] Semaine 2 : collecte et ingestion bronze
- Ingestion incrémentale vérifiée : 18 008 lignes → relance à vide : 18 008 → après une nouvelle
  collecte de 3 267 messages : 21 275 lignes (seuls les nouveaux fichiers sont traités).
- [ ] Semaine 3 : silver et gold
- [ ] Semaine 4 : orchestration et qualité des données
- [ ] Semaine 5 : tableau de bord et finalisation
