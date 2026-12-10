import json

import pytest
from click.testing import CliRunner

from bin.generate_dag_config import make_dag_config


@pytest.mark.parametrize(
    "env, distribution_id",
    [
        ("development", "E3D9OKA5K89734"),
        ("staging", "E2N2ABWO64W1J7"),
        ("production", "E3LYG3HVE9CU4I"),
    ],
)
def test_config_has_the_www_cloudfront_distribution_id_for_each_environment(
    tmp_path, env, distribution_id
):
    output_path = tmp_path / "config.json"

    result = CliRunner().invoke(
        make_dag_config, ["--env", env, "--output-path", str(output_path)]
    )

    assert result.exit_code == 0, result.output
    config = json.loads(output_path.read_text())
    assert config["www_cloudfront_distribution_id"] == distribution_id
