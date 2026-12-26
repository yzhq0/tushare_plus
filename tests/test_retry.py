"""Offline checks for request budgets and DataCube access failures."""

from io import BytesIO
import json
from unittest.mock import Mock, call

import pytest

from tushare_plus import APIResponseError, DataCubeAPI, PartitionPlan, TushareAPI


def response(code, msg="temporary"):
    return BytesIO(json.dumps({"code": code, "msg": msg, "data": {}}).encode())


def client_for(tmp_path, cls=DataCubeAPI, retries=3):
    client = cls(token="private-token", api_limits_file=str(tmp_path / "limits.csv"),
                 max_retries=retries, retry_jitter=0)
    client._retry_sleep = Mock()
    return client


@pytest.mark.parametrize("cls", [TushareAPI, DataCubeAPI])
@pytest.mark.parametrize("retries", [0, 1, 2, 3])
def test_persistent_service_error_obeys_retry_budget(tmp_path, cls, retries):
    client = client_for(tmp_path, cls, retries)
    client._urlopen = Mock(side_effect=lambda req: response(503))
    with pytest.raises(APIResponseError) as exc:
        client.get_data("fake", auto_paging=False)
    assert exc.value.code == 503
    assert client._urlopen.call_count == retries + 1
    assert client._retry_sleep.call_args_list == [call(i) for i in range(retries)]


@pytest.mark.parametrize("cls", [TushareAPI, DataCubeAPI])
def test_mixed_failures_share_budget_and_allow_last_attempt_success(tmp_path, cls):
    client = client_for(tmp_path, cls, retries=2)
    client._urlopen = Mock(side_effect=[response(500), TimeoutError(), response(0)])
    assert client._make_request("fake", {}, "") == {}
    assert client._urlopen.call_count == 3
    assert client._retry_sleep.call_count == 2


def test_timeout_on_final_attempt_does_not_restart_retry_loop(tmp_path, caplog):
    client = client_for(tmp_path, retries=2)
    client._urlopen = Mock(side_effect=[
        response(503), response(-1), TimeoutError("private-token"), response(0)
    ])
    with pytest.raises(Exception, match="after 2 retries") as exc:
        client._make_request("fake", {}, "")
    assert client._urlopen.call_count == 3
    assert client._retry_sleep.call_count == 2
    assert "private-token" not in str(exc.value) + caplog.text


@pytest.mark.parametrize("stage", ["single", "page", "probe", "fallback", "partition", "retry"])
def test_datacube_access_denied_stops_immediately(tmp_path, stage, caplog, monkeypatch):
    client = client_for(tmp_path)
    sleep = Mock()
    monkeypatch.setattr("tushare_plus.client.time.sleep", sleep)
    attempts = []

    def send(req):
        attempts.append(json.loads(req.data)["params"])
        if len(attempts) == 1:
            if stage == "fallback":
                raise TimeoutError()
            if stage == "retry":
                return response(503)
        return response(40203, "您没有接口访问权限 private-token")

    client._urlopen = send
    with pytest.raises(APIResponseError) as exc:
        if stage == "partition":
            plan = PartitionPlan("fake", [{"day": "20261222"}], tmp_path / "parts")
            client.execute_partition_plan(plan)
        elif stage == "page":
            client.get_data("fake", limit_per_request=3)
        else:
            client.get_data("fake", auto_paging=stage in ("probe", "fallback"))
    assert exc.value.code == 40203
    assert "访问权限" in str(exc.value)
    assert "private-token" not in str(exc.value) + caplog.text
    assert len(attempts) == (2 if stage in ("fallback", "retry") else 1)
    if stage == "fallback":
        assert attempts[1]["limit"] == 500000
    assert client._retry_sleep.call_count == (1 if stage == "retry" else 0)
    sleep.assert_not_called()
    assert client.limit_detector.get_api_limits("fake") is None
    assert "fake" not in client._api_info_cache


def test_tushare_keeps_its_own_40203_policy(tmp_path):
    client = client_for(tmp_path, TushareAPI)
    client._urlopen = Mock(side_effect=[response(40203), response(0)])
    assert client._make_request("fake", {}, "") == {}
    assert client._urlopen.call_count == 2


def test_datacube_string_permission_code_without_message(tmp_path):
    client = client_for(tmp_path)
    client._urlopen = Mock(side_effect=lambda req: BytesIO(b'{"code":"40203"}'))
    with pytest.raises(APIResponseError) as exc:
        client.get_api_info("fake")
    assert exc.value.code == "40203"
    assert client._urlopen.call_count == 1
    client._retry_sleep.assert_not_called()


def test_invalid_local_params_do_not_consume_retry_budget(tmp_path):
    client = client_for(tmp_path)
    client._urlopen = Mock()
    with pytest.raises(TypeError):
        client.get_data("fake", auto_paging=False, invalid=object())
    client._urlopen.assert_not_called()
    client._retry_sleep.assert_not_called()
