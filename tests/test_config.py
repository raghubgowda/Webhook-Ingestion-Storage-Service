import pytest

from config import Settings


def test_log_level_is_normalised_and_validated(make_settings):
    assert make_settings(log_level="debug").log_level == "DEBUG"
    with pytest.raises(ValueError):
        make_settings(log_level="loud")


def test_blank_optional_settings_count_as_unset(make_settings):
    settings = make_settings(event_handler="", webhook_secret_previous="")

    assert settings.event_handler is None
    assert settings.webhook_secret_previous is None


@pytest.mark.parametrize("blank", ["", "   "])
def test_blank_webhook_secret_is_rejected(make_settings, blank):
    with pytest.raises(ValueError):
        make_settings(webhook_secret=blank)


def test_validation_errors_do_not_echo_other_secrets(monkeypatch):
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)

    with pytest.raises(ValueError) as error:
        Settings(_env_file=None, webhook_secret_previous="rotated-out-secret")

    assert "webhook_secret" in str(error.value)
    assert "rotated-out-secret" not in str(error.value)
