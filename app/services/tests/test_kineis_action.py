"""Tests for Kineis auth and pull_telemetry actions (CONNECTORS-836)."""

import pytest
from unittest.mock import AsyncMock, MagicMock

import httpx
import pydantic

from app.actions.configurations import AuthenticateKineisConfig, BackfillTelemetryConfiguration, PullTelemetryConfiguration
from app.actions.handlers import action_auth, action_backfill_telemetry, action_pull_telemetry


@pytest.fixture
def integration_with_id():
    integration = MagicMock()
    integration.id = "550e8400-e29b-41d4-a716-446655440000"
    return integration


@pytest.fixture
def pull_telemetry_config():
    return PullTelemetryConfiguration(
        lookback_hours=4,
        page_size=100,
        use_realtime=False,  # tests use bulk path with mocked fetch_telemetry
    )


def test_pull_telemetry_config_rejects_both_device_refs_and_uids():
    """API allows only one of device_refs or device_uids (manual 1.3.1.2)."""
    with pytest.raises(pydantic.ValidationError) as exc_info:
        PullTelemetryConfiguration(
            lookback_hours=4,
            page_size=100,
            device_refs=["ref1"],
            device_uids=[1788],
        )
    assert "device_refs" in str(exc_info.value) or "device_uids" in str(exc_info.value)


def test_pull_telemetry_config_doppler_settle_hours_default_and_bounds():
    """doppler_settle_hours defaults to 6 and is bounded 0..48."""
    cfg = PullTelemetryConfiguration(lookback_hours=4, page_size=100, use_realtime=False)
    assert cfg.doppler_settle_hours == 6

    with pytest.raises(pydantic.ValidationError):
        PullTelemetryConfiguration(lookback_hours=4, page_size=100, doppler_settle_hours=-1)
    with pytest.raises(pydantic.ValidationError):
        PullTelemetryConfiguration(lookback_hours=4, page_size=100, doppler_settle_hours=49)

    bf = BackfillTelemetryConfiguration(lookback_hours=48, page_size=100)
    assert bf.doppler_settle_hours == 6


def test_backfill_config_requires_lookback_to_cover_settle_window():
    """Backfill lookback_hours must be >= 24 + doppler_settle_hours when settling."""
    # Too small: 24h lookback with a 6h settle window would drop held fixes.
    with pytest.raises(pydantic.ValidationError):
        BackfillTelemetryConfiguration(lookback_hours=24, page_size=100, doppler_settle_hours=6)
    # Exactly 24 + settle is allowed.
    ok = BackfillTelemetryConfiguration(lookback_hours=30, page_size=100, doppler_settle_hours=6)
    assert ok.lookback_hours == 30
    # Settling disabled: the lookback constraint does not apply.
    disabled = BackfillTelemetryConfiguration(lookback_hours=4, page_size=100, doppler_settle_hours=0)
    assert disabled.doppler_settle_hours == 0


@pytest.fixture
def authenticate_kineis_config():
    return AuthenticateKineisConfig(
        username="authuser",
        password=pydantic.SecretStr("authpass"),
        client_id="api-telemetry",
    )


@pytest.mark.asyncio
async def test_action_auth_success(mocker, integration_with_id, authenticate_kineis_config):
    """Auth action returns valid_credentials True when get_access_token succeeds."""
    mocker.patch(
        "app.actions.handlers.get_access_token",
        AsyncMock(return_value={"access_token": "x", "expires_in": 300}),
    )
    result = await action_auth(
        integration=integration_with_id,
        action_config=authenticate_kineis_config,
    )
    assert result["valid_credentials"] is True
    assert result["expires_in"] == 300


@pytest.mark.asyncio
async def test_action_auth_failure(mocker, integration_with_id, authenticate_kineis_config):
    """Auth action returns valid_credentials False and message when get_access_token fails."""
    mocker.patch(
        "app.actions.handlers.get_access_token",
        AsyncMock(
            side_effect=httpx.HTTPStatusError(
                "Unauthorized",
                request=MagicMock(),
                response=MagicMock(status_code=401),
            )
        ),
    )
    result = await action_auth(
        integration=integration_with_id,
        action_config=authenticate_kineis_config,
    )
    assert result["valid_credentials"] is False
    assert "message" in result


@pytest.mark.asyncio
async def test_action_pull_telemetry_sends_observations(
    mocker, integration_with_id, pull_telemetry_config, authenticate_kineis_config
):
    """Action fetches telemetry (using auth config), maps to observations, and sends to Gundi."""
    sample_messages = [
        {
            "deviceRef": "D1",
            "recordedAt": "2024-01-15T10:00:00.000Z",
            "gps": {"lat": -1.5, "lon": 30.2},
        },
        {
            "deviceRef": "D2",
            "recordedAt": "2024-01-15T11:00:00.000Z",
            "gps": {"lat": -1.6, "lon": 30.3},
        },
    ]

    mock_fetch = AsyncMock(return_value=sample_messages)
    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", mock_fetch)
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_pull_telemetry(
        integration=integration_with_id,
        action_config=pull_telemetry_config,
    )

    assert result["messages_fetched"] == 2
    assert result["observations_sent"] == 2
    assert result["skipped"] == 0
    mock_fetch.assert_called_once()
    mock_send.assert_called_once()
    call_kwargs = mock_send.call_args[1]
    assert call_kwargs["integration_id"] == integration_with_id.id
    observations = call_kwargs["observations"]
    assert len(observations) == 2
    assert observations[0]["source"] == "D1"
    assert observations[0]["location"] == {"lat": -1.5, "lon": 30.2}
    assert observations[1]["source"] == "D2"


@pytest.mark.asyncio
async def test_action_pull_telemetry_batches_large_result(
    mocker, integration_with_id, pull_telemetry_config, authenticate_kineis_config
):
    """Observations are sent in batches (OBSERVATION_BATCH_SIZE)."""
    from app.actions.handlers import OBSERVATION_BATCH_SIZE

    # 2.5 batches worth
    n = OBSERVATION_BATCH_SIZE * 2 + 50
    sample_messages = [
        {
            "deviceRef": f"D{i}",
            "recordedAt": "2024-01-15T10:00:00.000Z",
            "gps": {"lat": 5.0, "lon": 10.0},
        }
        for i in range(n)
    ]

    mock_fetch = AsyncMock(return_value=sample_messages)
    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", mock_fetch)
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_pull_telemetry(
        integration=integration_with_id,
        action_config=pull_telemetry_config,
    )

    assert result["observations_sent"] == n
    assert mock_send.call_count == 3  # 200 + 200 + 50
    calls = mock_send.call_args_list
    assert len(calls[0][1]["observations"]) == OBSERVATION_BATCH_SIZE
    assert len(calls[1][1]["observations"]) == OBSERVATION_BATCH_SIZE
    assert len(calls[2][1]["observations"]) == 50


@pytest.mark.asyncio
async def test_action_pull_telemetry_uses_realtime_when_checkpoint_stored(
    mocker, integration_with_id, authenticate_kineis_config
):
    """When use_realtime is True and state has checkpoint, call fetch_telemetry_realtime and persist new checkpoint."""
    action_config = PullTelemetryConfiguration(
        lookback_hours=4,
        page_size=100,
        use_realtime=True,
    )
    sample_messages = [
        {"deviceRef": "R1", "msgTs": 1705312800000, "gpsLocLat": -1.0, "gpsLocLon": 30.0},
    ]
    mock_realtime = AsyncMock(return_value=(sample_messages, 12345))
    mock_state_get = AsyncMock(return_value={"kineis_realtime_checkpoint": 0})
    mock_state_set = AsyncMock(return_value=None)
    mocker.patch("app.actions.handlers.fetch_telemetry_realtime", mock_realtime)
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock())
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", AsyncMock(return_value={}))
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)
    state_mgr = MagicMock()
    state_mgr.get_state = mock_state_get
    state_mgr.set_state = mock_state_set
    mocker.patch("app.actions.handlers.IntegrationStateManager", return_value=state_mgr)

    result = await action_pull_telemetry(
        integration=integration_with_id,
        action_config=action_config,
    )

    assert result["messages_fetched"] == 1
    mock_realtime.assert_called_once()
    assert mock_realtime.call_args[1]["checkpoint"] == 0
    mock_state_set.assert_called_once()
    call_state = mock_state_set.call_args[0]
    assert call_state[2] == {"kineis_realtime_checkpoint": 12345, "kineis_doppler_buffer": {}}


@pytest.mark.asyncio
async def test_action_pull_telemetry_source_name_from_device_list(
    mocker, integration_with_id, pull_telemetry_config, authenticate_kineis_config
):
    """When fetch_device_list returns customerName, observations get source_name 'source (customerName)'."""
    sample_messages = [
        {
            "deviceUid": 67899,
            "deviceRef": "7896",
            "gpsLocLat": 20.45,
            "gpsLocLon": 58.77,
            "msgTs": 1705312800000,
        },
    ]
    sample_devices = [
        {"deviceUid": 67899, "deviceRef": "7896", "customerName": "WILDLIFE COMPUTER"},
    ]
    mock_fetch_telemetry = AsyncMock(return_value=sample_messages)
    mock_fetch_device_list = AsyncMock(return_value=sample_devices)
    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", mock_fetch_telemetry)
    mocker.patch("app.actions.handlers.fetch_device_list", mock_fetch_device_list)
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_pull_telemetry(
        integration=integration_with_id,
        action_config=pull_telemetry_config,
    )

    assert result["observations_sent"] == 1
    mock_fetch_device_list.assert_called_once()
    observations = mock_send.call_args[1]["observations"]
    assert len(observations) == 1
    assert observations[0]["source"] == "7896"
    assert observations[0]["source_name"] == "7896 (WILDLIFE COMPUTER)"


@pytest.mark.asyncio
async def test_action_pull_telemetry_no_messages(
    mocker, integration_with_id, pull_telemetry_config, authenticate_kineis_config
):
    """When no messages are returned, early-return without calling send or device list."""
    mock_fetch = AsyncMock(return_value=[])
    mock_send = AsyncMock(return_value={})
    mock_device_list = AsyncMock(return_value=[])
    mock_log = AsyncMock()
    mocker.patch("app.actions.handlers.fetch_telemetry", mock_fetch)
    mocker.patch("app.actions.handlers.fetch_device_list", mock_device_list)
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", mock_log)
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_pull_telemetry(
        integration=integration_with_id,
        action_config=pull_telemetry_config,
    )

    assert result == {"messages_fetched": 0, "observations_sent": 0, "skipped": 0}
    mock_send.assert_not_called()
    mock_device_list.assert_not_called()
    # Should log "No new telemetry messages"
    log_calls = [call for call in mock_log.call_args_list if "No new telemetry" in str(call)]
    assert len(log_calls) == 1


@pytest.mark.asyncio
async def test_action_pull_telemetry_all_skipped_logs_warning(
    mocker, integration_with_id, pull_telemetry_config, authenticate_kineis_config
):
    """When messages are fetched but all are skipped, log a WARNING with skip reasons."""
    # Messages with no location — all will be skipped
    sample_messages = [
        {"deviceRef": "D1", "msgDatetime": "2024-01-15T10:00:00Z", "msgType": "operation-mo-event"},
        {"deviceRef": "D2", "msgDatetime": "2024-01-15T11:00:00Z", "msgType": "operation-mo-event"},
    ]
    mock_fetch = AsyncMock(return_value=sample_messages)
    mock_send = AsyncMock(return_value={})
    mock_log = AsyncMock()
    mocker.patch("app.actions.handlers.fetch_telemetry", mock_fetch)
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", mock_log)
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_pull_telemetry(
        integration=integration_with_id,
        action_config=pull_telemetry_config,
    )

    assert result["messages_fetched"] == 2
    assert result["observations_sent"] == 0
    assert result["skipped"] == 2
    mock_send.assert_not_called()
    # Should log WARNING with "No observations could be created"
    warning_calls = [
        call for call in mock_log.call_args_list
        if "No observations could be created" in str(call)
    ]
    assert len(warning_calls) == 1
    log_data = warning_calls[0][1]["data"]
    assert "skip_reasons" in log_data
    assert log_data["skip_reasons"]["no_location"] == 2


# --- action_backfill_telemetry tests ---

@pytest.fixture
def backfill_telemetry_config():
    # Settling disabled here so the pre-existing backfill tests (which assert all
    # observations are sent) are unaffected; settling has its own dedicated tests.
    return BackfillTelemetryConfiguration(lookback_hours=24, page_size=100, doppler_settle_hours=0)


@pytest.mark.asyncio
async def test_action_backfill_telemetry_sends_observations(
    mocker, integration_with_id, backfill_telemetry_config, authenticate_kineis_config
):
    """Backfill fetches via bulk API, maps Doppler observations, and sends to Gundi."""
    sample_messages = [
        {
            "deviceRef": "D1",
            "msgDatetime": "2024-01-15T10:00:00.000Z",
            "dopplerLocLat": -1.5,
            "dopplerLocLon": 30.2,
            "dopplerDatetime": "2024-01-15T10:00:00.000Z",
        },
        {
            "deviceRef": "D2",
            "msgDatetime": "2024-01-15T11:00:00.000Z",
            "dopplerLocLat": -1.6,
            "dopplerLocLon": 30.3,
            "dopplerDatetime": "2024-01-15T11:00:00.000Z",
        },
    ]
    mock_fetch = AsyncMock(return_value=sample_messages)
    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", mock_fetch)
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_backfill_telemetry(
        integration=integration_with_id,
        action_config=backfill_telemetry_config,
    )

    assert result["messages_fetched"] == 2
    assert result["observations_sent"] == 2
    assert result["skipped"] == 0
    call_kwargs = mock_fetch.call_args[1]
    assert "from_datetime" in call_kwargs
    assert "to_datetime" in call_kwargs
    mock_send.assert_called_once()
    observations = mock_send.call_args[1]["observations"]
    assert len(observations) == 2
    assert observations[0]["source"] == "D1"
    assert observations[1]["source"] == "D2"


@pytest.mark.asyncio
async def test_action_backfill_telemetry_no_messages(
    mocker, integration_with_id, backfill_telemetry_config, authenticate_kineis_config
):
    """When no messages returned, early-return without calling send or device list."""
    mock_send = AsyncMock(return_value={})
    mock_device_list = AsyncMock(return_value=[])
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.fetch_device_list", mock_device_list)
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_backfill_telemetry(
        integration=integration_with_id,
        action_config=backfill_telemetry_config,
    )

    assert result == {"messages_fetched": 0, "observations_sent": 0, "skipped": 0}
    mock_send.assert_not_called()
    mock_device_list.assert_not_called()


@pytest.mark.asyncio
async def test_action_backfill_telemetry_all_skipped_logs_warning(
    mocker, integration_with_id, backfill_telemetry_config, authenticate_kineis_config
):
    """When all messages have no location, log WARNING and return skipped count."""
    sample_messages = [
        {"deviceRef": "D1", "msgDatetime": "2024-01-15T10:00:00Z"},
        {"deviceRef": "D2", "msgDatetime": "2024-01-15T11:00:00Z"},
    ]
    mock_send = AsyncMock(return_value={})
    mock_log = AsyncMock()
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock(return_value=sample_messages))
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", mock_log)
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_backfill_telemetry(
        integration=integration_with_id,
        action_config=backfill_telemetry_config,
    )

    assert result["messages_fetched"] == 2
    assert result["observations_sent"] == 0
    assert result["skipped"] == 2
    mock_send.assert_not_called()
    warning_calls = [
        call for call in mock_log.call_args_list
        if "no observations could be created" in str(call).lower()
    ]
    assert len(warning_calls) == 1
    log_data = warning_calls[0][1]["data"]
    assert "skip_reasons" in log_data
    assert log_data["skip_reasons"]["no_location"] == 2


@pytest.mark.asyncio
async def test_action_pull_telemetry_collapses_doppler_revisions(
    mocker, integration_with_id, authenticate_kineis_config
):
    """Two revisions of one dopplerLocId collapse to a single observation (highest revision)."""
    config = PullTelemetryConfiguration(
        lookback_hours=4, page_size=100, use_realtime=False, doppler_settle_hours=0,
    )
    messages = [
        {
            "deviceRef": "45020", "dopplerLocId": 11, "dopplerRevision": 0,
            "dopplerDatetime": "2026-05-17T01:28:53.197",
            "dopplerLocLat": -46.60373, "dopplerLocLon": 168.33551, "dopplerLocClass": "B",
        },
        {
            "deviceRef": "45020", "dopplerLocId": 11, "dopplerRevision": 2,
            "dopplerDatetime": "2026-05-17T01:31:09.327",
            "dopplerLocLat": -46.68636, "dopplerLocLon": 168.31857, "dopplerLocClass": "2",
        },
    ]
    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock(return_value=messages))
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_pull_telemetry(
        integration=integration_with_id, action_config=config,
    )

    assert result["messages_fetched"] == 2
    assert result["observations_sent"] == 1
    sent = mock_send.call_args[1]["observations"]
    assert len(sent) == 1
    assert sent[0]["additional"]["dopplerRevision"] == 2
    assert sent[0]["location"]["lat"] == -46.68636


@pytest.mark.asyncio
async def test_action_backfill_telemetry_collapses_doppler_revisions(
    mocker, integration_with_id, authenticate_kineis_config
):
    """Backfill collapses two revisions of one dopplerLocId to the highest revision."""
    config = BackfillTelemetryConfiguration(
        lookback_hours=24, page_size=100, doppler_settle_hours=0,
    )
    messages = [
        {
            "deviceRef": "45020", "dopplerLocId": 12, "dopplerRevision": 1,
            "dopplerDatetime": "2026-05-17T01:53:40.901",
            "dopplerLocLat": -46.6201, "dopplerLocLon": 168.34167, "dopplerLocClass": "B",
        },
        {
            "deviceRef": "45020", "dopplerLocId": 12, "dopplerRevision": 2,
            "dopplerDatetime": "2026-05-17T01:55:11.781",
            "dopplerLocLat": -46.73484, "dopplerLocLon": 168.30432, "dopplerLocClass": "2",
        },
    ]
    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock(return_value=messages))
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    result = await action_backfill_telemetry(
        integration=integration_with_id, action_config=config,
    )

    assert result["messages_fetched"] == 2
    assert result["observations_sent"] == 1
    sent = mock_send.call_args[1]["observations"]
    assert len(sent) == 1
    assert sent[0]["additional"]["dopplerRevision"] == 2
    assert sent[0]["location"]["lat"] == -46.73484


@pytest.mark.asyncio
async def test_action_pull_telemetry_held_fixes_log_info_not_warning(
    mocker, integration_with_id, authenticate_kineis_config
):
    """When all Doppler fixes are held by the settle window, log INFO (not WARNING)."""
    from datetime import datetime, timezone
    from gundi_core.events import LogLevel

    config = PullTelemetryConfiguration(
        lookback_hours=4, page_size=100, use_realtime=False, doppler_settle_hours=6,
    )
    # Fix is ~5 min before the patched 'now' -> within the 6h window -> held.
    messages = [{
        "deviceRef": "45020", "dopplerLocId": 11, "dopplerRevision": 0,
        "dopplerDatetime": "2026-05-17T01:55:00.000",
        "dopplerLocLat": -46.7, "dopplerLocLon": 168.3, "dopplerLocClass": "2",
    }]
    mock_send = AsyncMock(return_value={})
    mock_log = AsyncMock()
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock(return_value=messages))
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", mock_log)
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)
    mocker.patch(
        "app.actions.handlers._utc_now",
        return_value=datetime(2026, 5, 17, 2, 0, 0, tzinfo=timezone.utc),
    )

    result = await action_pull_telemetry(
        integration=integration_with_id, action_config=config,
    )

    assert result["observations_sent"] == 0
    mock_send.assert_not_called()
    held_calls = [
        c for c in mock_log.call_args_list
        if "awaiting settle window" in (c.kwargs.get("title") or "")
    ]
    assert held_calls, "expected a 'awaiting settle window' summary log"
    assert held_calls[0].kwargs["level"] == LogLevel.INFO
    assert all(c.kwargs.get("level") != LogLevel.WARNING for c in mock_log.call_args_list)


@pytest.mark.asyncio
async def test_realtime_buffers_then_emits_settled_fix(
    mocker, integration_with_id, authenticate_kineis_config
):
    """A Doppler fix is buffered while unsettled (run 1) and emitted once settled (run 2)."""
    from datetime import datetime, timezone

    config = PullTelemetryConfiguration(
        lookback_hours=4, page_size=100, use_realtime=True, doppler_settle_hours=6,
    )

    store = {}

    async def fake_get_state(integration_id, action_id, source_id="no-source"):
        return dict(store)

    async def fake_set_state(integration_id, action_id, state, source_id="no-source"):
        store.clear()
        store.update(state)

    state_mgr = MagicMock()
    state_mgr.get_state = AsyncMock(side_effect=fake_get_state)
    state_mgr.set_state = AsyncMock(side_effect=fake_set_state)
    mocker.patch("app.actions.handlers.IntegrationStateManager", return_value=state_mgr)

    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock())
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    fix_dt = "2026-05-17T01:55:00.000"
    msg = {
        "deviceRef": "45020", "dopplerLocId": 11, "dopplerRevision": 0,
        "dopplerDatetime": fix_dt, "dopplerLocLat": -46.7, "dopplerLocLon": 168.3,
        "dopplerLocClass": "2",
    }

    mocker.patch("app.actions.handlers.fetch_telemetry_realtime",
                 AsyncMock(return_value=([msg], 100)))
    mocker.patch("app.actions.handlers._utc_now",
                 return_value=datetime(2026, 5, 17, 2, 0, 0, tzinfo=timezone.utc))
    r1 = await action_pull_telemetry(integration=integration_with_id, action_config=config)
    assert r1["observations_sent"] == 0
    assert "45020|11" in store["kineis_doppler_buffer"]

    mocker.patch("app.actions.handlers.fetch_telemetry_realtime",
                 AsyncMock(return_value=([], 101)))
    mocker.patch("app.actions.handlers._utc_now",
                 return_value=datetime(2026, 5, 17, 9, 0, 0, tzinfo=timezone.utc))
    r2 = await action_pull_telemetry(integration=integration_with_id, action_config=config)
    assert r2["observations_sent"] == 1
    sent = mock_send.call_args[1]["observations"]
    assert sent[0]["additional"]["dopplerLocId"] == 11
    assert store["kineis_doppler_buffer"] == {}
    assert store["kineis_realtime_checkpoint"] == 101


@pytest.mark.asyncio
async def test_realtime_emits_settled_and_buffers_unsettled_same_run(
    mocker, integration_with_id, authenticate_kineis_config
):
    """One run with a settled fix (emitted) and an unsettled fix (buffered)."""
    from datetime import datetime, timezone

    config = PullTelemetryConfiguration(
        lookback_hours=4, page_size=100, use_realtime=True, doppler_settle_hours=6,
    )
    store = {}

    async def fake_get_state(integration_id, action_id, source_id="no-source"):
        return dict(store)

    async def fake_set_state(integration_id, action_id, state, source_id="no-source"):
        store.clear(); store.update(state)

    state_mgr = MagicMock()
    state_mgr.get_state = AsyncMock(side_effect=fake_get_state)
    state_mgr.set_state = AsyncMock(side_effect=fake_set_state)
    mocker.patch("app.actions.handlers.IntegrationStateManager", return_value=state_mgr)

    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock())
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)
    mocker.patch("app.actions.handlers._utc_now",
                 return_value=datetime(2026, 5, 17, 9, 0, 0, tzinfo=timezone.utc))

    settled = {  # ~7h before now -> settled, emitted
        "deviceRef": "45020", "dopplerLocId": 11, "dopplerRevision": 2,
        "dopplerDatetime": "2026-05-17T02:00:00.000",
        "dopplerLocLat": -46.6, "dopplerLocLon": 168.3, "dopplerLocClass": "2",
    }
    unsettled = {  # ~5 min before now -> buffered
        "deviceRef": "45020", "dopplerLocId": 99, "dopplerRevision": 0,
        "dopplerDatetime": "2026-05-17T08:55:00.000",
        "dopplerLocLat": -46.7, "dopplerLocLon": 168.4, "dopplerLocClass": "2",
    }
    mocker.patch("app.actions.handlers.fetch_telemetry_realtime",
                 AsyncMock(return_value=([settled, unsettled], 100)))

    result = await action_pull_telemetry(integration=integration_with_id, action_config=config)
    assert result["observations_sent"] == 1
    sent = mock_send.call_args[1]["observations"]
    assert sent[0]["additional"]["dopplerLocId"] == 11
    assert list(store["kineis_doppler_buffer"].keys()) == ["45020|99"]


@pytest.mark.parametrize("config_class", [PullTelemetryConfiguration, BackfillTelemetryConfiguration])
@pytest.mark.parametrize("configured, expected", [(None, "unassigned"), ("", "unassigned"), ("  elephant ", "elephant")])
def test_subject_type_defaults_to_unassigned(config_class, configured, expected):
    data = {"doppler_settle_hours": 0} if configured is None else {"doppler_settle_hours": 0, "subject_type": configured}

    assert config_class.parse_obj(data).subject_type == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("action, config", [
    (action_pull_telemetry, PullTelemetryConfiguration(use_realtime=False, subject_type="elephant")),
    (action_backfill_telemetry, BackfillTelemetryConfiguration(doppler_settle_hours=0, subject_type="elephant")),
])
async def test_observations_carry_the_configured_subject_type(
    mocker, integration_with_id, authenticate_kineis_config, action, config
):
    sample_messages = [
        {"deviceRef": "D1", "recordedAt": "2024-01-15T10:00:00.000Z", "gps": {"lat": -1.5, "lon": 30.2}},
        {"deviceRef": "D2", "recordedAt": "2024-01-15T11:00:00.000Z", "gps": {"lat": -1.6, "lon": 30.3}},
    ]
    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock(return_value=sample_messages))
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)

    await action(integration=integration_with_id, action_config=config)

    observations = mock_send.call_args[1]["observations"]
    assert [o["subject_type"] for o in observations] == ["elephant", "elephant"]


@pytest.mark.asyncio
async def test_realtime_buffered_doppler_fix_gets_the_current_subject_type(
    mocker, integration_with_id, authenticate_kineis_config
):
    from datetime import datetime, timezone

    buffered = {
        "source": "45020", "type": "tracking-device", "subject_type": "unassigned",
        "recorded_at": "2026-05-17T01:55:00+00:00", "location": {"lat": -46.7, "lon": 168.3},
        "location_type": "doppler", "additional": {"dopplerLocId": 11, "dopplerRevision": 0},
    }
    store = {"kineis_realtime_checkpoint": 100, "kineis_doppler_buffer": {"45020|11": buffered}}

    async def fake_get_state(integration_id, action_id, source_id="no-source"):
        return dict(store)

    async def fake_set_state(integration_id, action_id, state, source_id="no-source"):
        store.clear(); store.update(state)

    state_mgr = MagicMock()
    state_mgr.get_state = AsyncMock(side_effect=fake_get_state)
    state_mgr.set_state = AsyncMock(side_effect=fake_set_state)
    mocker.patch("app.actions.handlers.IntegrationStateManager", return_value=state_mgr)

    mock_send = AsyncMock(return_value={})
    mocker.patch("app.actions.handlers.fetch_telemetry", AsyncMock())
    mocker.patch("app.actions.handlers.fetch_device_list", AsyncMock(return_value=[]))
    mocker.patch("app.actions.handlers.send_observations_to_gundi", mock_send)
    mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    mocker.patch("app.actions.handlers.get_auth_config", return_value=authenticate_kineis_config)
    mocker.patch("app.actions.handlers.fetch_telemetry_realtime", AsyncMock(return_value=([], 101)))
    mocker.patch("app.actions.handlers._utc_now",
                 return_value=datetime(2026, 5, 17, 9, 0, 0, tzinfo=timezone.utc))
    config = PullTelemetryConfiguration(use_realtime=True, doppler_settle_hours=6, subject_type="elephant")

    result = await action_pull_telemetry(integration=integration_with_id, action_config=config)

    assert result["observations_sent"] == 1
    sent = mock_send.call_args[1]["observations"]
    assert sent[0]["additional"]["dopplerLocId"] == 11
    assert sent[0]["subject_type"] == "elephant"


def test_type_description_defaults_to_the_portal_text():
    from app import settings

    assert settings.INTEGRATION_TYPE_DESCRIPTION == "Animal locations from Kineis nanosatellite tags."
