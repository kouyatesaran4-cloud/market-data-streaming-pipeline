from datetime import datetime
from decimal import Decimal

from market_pipeline.transformations import construire_url, parse_trades, aggregate_minute

SCHEMA_BRONZE = "message_brut string, fichier_source string, heure_ingestion timestamp"
SCHEMA_SILVER = ("symbole string, id_transaction long, prix decimal(18,8), "
                 "quantite decimal(18,8), montant decimal(28,8), heure_transaction timestamp")


def message(symbole="BTCUSDT", id_t=1, prix="100.00000000", quantite="2.00000000"):
    """Fabrique un faux message Binance."""
    return (f'{{"e":"trade","E":1797246223190,"s":"{symbole}","t":{id_t},'
            f'"p":"{prix}","q":"{quantite}","T":1797246223189,"m":true,"M":true}}')


def bronze(spark, messages):
    lignes = [(m, "fichier.json", datetime(2026, 12, 14, 12, 0, 0)) for m in messages]
    return spark.createDataFrame(lignes, SCHEMA_BRONZE)


# --- Test sans Spark ---
def test_construire_url():
    url = construire_url(["btcusdt", "ethusdt"])
    assert url == ("wss://data-stream.binance.vision/stream"
                   "?streams=btcusdt@trade/ethusdt@trade")


# --- Tests de la silver ---
def test_parse_trades_types_et_montant(spark):
    ligne = parse_trades(bronze(spark, [message(prix="100.50000000", quantite="2.00000000")])).first()
    assert ligne["symbole"] == "BTCUSDT"
    assert ligne["prix"] == Decimal("100.5")
    assert ligne["montant"] == Decimal("201")           # 100,5 x 2
    assert ligne["heure_transaction"].year == 2026


def test_parse_trades_ecarte_les_lignes_aberrantes(spark):
    messages = [
        message(id_t=1),                                # valide
        message(id_t=2, prix="0.00000000"),             # prix nul
        message(id_t=3, quantite="-1.00000000"),        # quantité négative
    ]
    assert parse_trades(bronze(spark, messages)).count() == 1


def test_parse_trades_supprime_les_doublons(spark):
    messages = [message(id_t=1), message(id_t=1)]       # même paire, même numéro
    assert parse_trades(bronze(spark, messages)).count() == 1


def test_parse_trades_garde_meme_numero_sur_deux_paires(spark):
    # Le numéro de transaction n'est unique que par paire : pas un doublon
    messages = [message(symbole="BTCUSDT", id_t=1), message(symbole="ETHUSDT", id_t=1)]
    assert parse_trades(bronze(spark, messages)).count() == 2


# --- Test de la gold ---
def test_aggregate_minute(spark):
    def ligne(id_t, prix, quantite, h, m, s):
        p, q = Decimal(prix), Decimal(quantite)
        return ("BTCUSDT", id_t, p, q, p * q, datetime(2026, 12, 14, h, m, s))

    silver = spark.createDataFrame([
        ligne(1, "100", "1", 12, 0, 10),
        ligne(2, "110", "1", 12, 0, 20),
        ligne(3, "105", "2", 12, 0, 50),
        ligne(4, "200", "1", 12, 1, 5),                 # une autre minute
    ], SCHEMA_SILVER)

    resultat = aggregate_minute(silver).orderBy("minute").collect()
    assert len(resultat) == 2                           # deux minutes

    m1 = resultat[0]
    assert m1["nb_transactions"] == 3
    assert m1["prix_ouverture"] == Decimal("100")
    assert m1["prix_cloture"] == Decimal("105")
    assert m1["prix_bas"] == Decimal("100")
    assert m1["prix_haut"] == Decimal("110")
    assert float(m1["vwap"]) == 105.0                   # (100 + 110 + 210) / 4
    assert float(m1["variation_pct"]) == 5.0
    assert float(m1["amplitude_pct"]) == 10.0
