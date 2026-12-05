from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F


_PLAYER_FEATURE_PAIRS = (
    ("player_a_rank", "player_b_rank"),
    ("player_a_rank_missing", "player_b_rank_missing"),
    ("sets_a", "sets_b"),
    ("games_a", "games_b"),
    ("regular_score_a", "regular_score_b"),
    ("tiebreak_score_a", "tiebreak_score_b"),
)


def _swap_players(features):
    swapped = {"player_a_is_serving": 1.0 - F.col("player_a_is_serving")}
    for player_a, player_b in _PLAYER_FEATURE_PAIRS:
        swapped[player_a] = F.col(player_b)
        swapped[player_b] = F.col(player_a)
    return features.withColumns(swapped)


def predict_match_probability(model, features):
    reversed_predictions = model.transform(_swap_players(features)).select(
        *features.columns,
        (1.0 - vector_to_array("probability")[1]).alias("_reversed_player_a_probability"),
    )
    predictions = model.transform(_swap_players(reversed_predictions))
    probability_a = vector_to_array("probability")[1]
    return predictions.select(
        *features.columns,
        ((probability_a + F.col("_reversed_player_a_probability")) / 2.0).alias(
            "predicted_player_a_probability"
        ),
    )
