"""Transformations du pipeline : fonctions testables, sans dépendance à Databricks."""
from pyspark.sql import DataFrame, functions as F


def construire_url(paires):
    """Construit l'adresse du flux Binance pour une liste de paires (ex. ['btcusdt'])."""
    flux = "/".join(f"{p}@trade" for p in paires)
    return f"wss://data-stream.binance.vision/stream?streams={flux}"


def parse_trades(bronze: DataFrame) -> DataFrame:
    """Transforme les messages bruts de la bronze en lignes typées (couche silver)."""
    propre = bronze.select(
        F.get_json_object("message_brut", "$.s").alias("symbole"),
        F.get_json_object("message_brut", "$.t").cast("long").alias("id_transaction"),
        F.get_json_object("message_brut", "$.p").cast("decimal(18,8)").alias("prix"),
        F.get_json_object("message_brut", "$.q").cast("decimal(18,8)").alias("quantite"),
        F.get_json_object("message_brut", "$.m").cast("boolean").alias("acheteur_maker"),
        F.expr("timestamp_millis(cast(get_json_object(message_brut, '$.T') as long))")
            .alias("heure_transaction"),
        "heure_ingestion",
        "fichier_source",
    )

    # Montant de la transaction = prix x quantité
    propre = propre.withColumn(
        "montant", (F.col("prix") * F.col("quantite")).cast("decimal(28,8)"))

    # On écarte les lignes aberrantes (champs vides, prix ou quantité nuls ou négatifs)
    propre = propre.filter(
        "symbole IS NOT NULL AND id_transaction IS NOT NULL "
        "AND prix > 0 AND quantite > 0 AND heure_transaction IS NOT NULL")

    # Doublons : la clé est la paire + le numéro de transaction
    return propre.dropDuplicates(["symbole", "id_transaction"])


def aggregate_minute(silver: DataFrame) -> DataFrame:
    """Agrège la silver par paire et par minute (couche gold)."""
    return (silver
        .groupBy("symbole", F.window("heure_transaction", "1 minute").alias("fenetre"))
        .agg(
            F.count("*").alias("nb_transactions"),
            F.sum("quantite").alias("volume"),
            F.sum("montant").alias("montant_total"),
            F.min("prix").alias("prix_bas"),
            F.max("prix").alias("prix_haut"),
            F.min_by("prix", F.struct("heure_transaction", "id_transaction")).alias("prix_ouverture"),
            F.max_by("prix", F.struct("heure_transaction", "id_transaction")).alias("prix_cloture"),
            F.min("heure_transaction").alias("premiere_transaction"),
            F.max("heure_transaction").alias("derniere_transaction"),
        )
        .withColumn("minute", F.col("fenetre.start"))
        .drop("fenetre")
        .withColumn("vwap", F.round(F.col("montant_total") / F.col("volume"), 4))
        .withColumn("variation_pct", F.round(
            (F.col("prix_cloture") - F.col("prix_ouverture")) / F.col("prix_ouverture") * 100, 4))
        .withColumn("amplitude_pct", F.round(
            (F.col("prix_haut") - F.col("prix_bas")) / F.col("prix_ouverture") * 100, 4))
    )
