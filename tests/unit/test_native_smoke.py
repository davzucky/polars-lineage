from importlib.metadata import version

from polars_lineage import __version__, core_version


def test_versions_agree_with_distribution_metadata() -> None:
    assert __version__ == core_version() == version("polars-lineage")
