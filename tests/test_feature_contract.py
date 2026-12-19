from ml.config import load_modeling_config, model_feature_columns
from ml.feature_pipeline import build_preprocessing_pipeline, prepare_ml_frame
from tests.helpers import valid_gold_row


def test_feature_groups_are_unique():
    config = load_modeling_config()
    features = model_feature_columns(config)
    assert len(features) == len(set(features))


def test_preprocessing_pipeline_fits_synthetic_data(spark):
    config = load_modeling_config()
    frame = prepare_ml_frame(
        spark.createDataFrame(
            [
                valid_gold_row(config, machine_id="m_1", event_time_s=10, will_cpu_overload_next_5m=0),
                valid_gold_row(config, machine_id="m_2", event_time_s=20, will_cpu_overload_next_5m=1),
            ]
        ),
        config,
    )
    model = build_preprocessing_pipeline(config, scale_features=True).fit(frame)
    transformed = model.transform(frame)
    assert "features" in transformed.columns
    assert transformed.count() == 2
