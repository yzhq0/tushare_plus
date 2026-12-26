"""Check public types, provider defaults and shared download behavior offline."""

from inspect import isabstract
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock

import pytest

from tushare_plus import BaseAPI, DataCubeAPI, TushareAPI
from tushare_plus import client as module


def test_public_clients_are_peers_with_stable_checkpoint_names(tmp_path):
    assert isabstract(BaseAPI)
    assert not issubclass(DataCubeAPI, TushareAPI)
    assert not issubclass(TushareAPI, DataCubeAPI)
    for cls in (TushareAPI, DataCubeAPI):
        client = cls(token="unit", api_limits_file=str(tmp_path / (cls.__name__ + ".csv")))
        assert isinstance(client, BaseAPI)
        assert cls.get_data is BaseAPI.get_data
        assert cls.execute_partition_plan is BaseAPI.execute_partition_plan
        assert client._source_identity()["client_class"] == "tushare_plus.client." + cls.__name__


@pytest.mark.parametrize("cls,own,other", [
    (DataCubeAPI, "DATACUBE_TOKEN", "TUSHARE_TOKEN"),
    (TushareAPI, "TUSHARE_TOKEN", "DATACUBE_TOKEN"),
])
def test_tokens_do_not_fall_back_to_other_provider(tmp_path, monkeypatch, cls, own, other):
    path = str(tmp_path / "limits.csv")
    monkeypatch.delenv(own, raising=False)
    monkeypatch.setenv(other, "unrelated")
    with pytest.raises(ValueError, match=own):
        cls(api_limits_file=path)
    monkeypatch.setenv(own, "mine")
    assert cls(api_limits_file=path).token == "mine"
    assert cls(token="explicit", api_limits_file=path).token == "explicit"


def test_configuration_is_independent(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    ts = TushareAPI(token="unit")
    dc = DataCubeAPI(token="unit")
    assert ts.api_url == "http://api.tushare.pro"
    assert ts.use_env_proxy and ts.enable_rate_limit
    assert dc.api_url == "https://datacubeapi.foundersc.com"
    assert not dc.use_env_proxy and not dc.enable_rate_limit
    assert Path(ts.limit_detector.csv_path).name == "tushare_api_limits.csv"
    assert Path(dc.limit_detector.csv_path).name == "datacube_api_limits.csv"
    ts.limit_detector.save_api_limits("fake", 10, 60)
    assert dc.limit_detector.get_api_limits("fake") is None
    ts.add_api_params("fund_nav", {"nav_date": "20261222"})
    assert dc._api_required_params["fund_nav"] == {"end_date": "20250506"}
    assert ts._should_retry(40203) and not dc._should_retry(40203)


def test_datacube_combined_probe_never_sends_rate_requests(tmp_path, monkeypatch):
    monkeypatch.setattr(module.TushareAPI, "_detect_rate_limit", lambda *a: pytest.fail("Tushare probe"))
    dc = DataCubeAPI(token="unit", api_limits_file=str(tmp_path / "limits.csv"))
    dc._urlopen = Mock(side_effect=[BytesIO(
        b'{"code":0,"data":{"fields":["x"],"items":[[1]],"has_more":false}}'
    )])
    assert dc._detect_api_limits("fake") == (2, 0)
    dc._urlopen.assert_called_once()


def test_tushare_rate_detection_remains_provider_specific(tmp_path):
    ts = TushareAPI(token="unit", api_limits_file=str(tmp_path / "limits.csv"))
    ts._urlopen = Mock(side_effect=[
        BytesIO(b'{"code":0}'), BytesIO(b'{"code":0}'),
        BytesIO('{"code":40203,"msg":"每分钟最多访问2次"}'.encode("utf-8")),
    ])
    assert ts._detect_rate_limit("fake") == 2
    assert ts._urlopen.call_count == 3
