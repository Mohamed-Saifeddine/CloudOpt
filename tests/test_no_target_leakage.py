from copy import deepcopy

import pytest

from ml.config import forbidden_feature_matches, load_modeling_config, validate_modeling_config


def test_current_configuration_has_no_forbidden_features():
    config = load_modeling_config()
    assert forbidden_feature_matches(config) == {}


def test_future_feature_is_rejected():
    config = deepcopy(load_modeling_config())
    config.pop("_config_path", None)
    config["numeric_features"].append("future_cpu_max_5m")
    with pytest.raises(ValueError, match="Forbidden model features"):
        validate_modeling_config(config)
