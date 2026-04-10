from __future__ import annotations

import sys
import os

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


class TestSettings:
    def test_defaults(self, monkeypatch):
        # Clear any env vars that could override defaults
        for key in ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC_PREFIX", "EVENTS_PER_SECOND", "LOG_LEVEL"):
            monkeypatch.delenv(key, raising=False)

        # Re-import to get a fresh Settings() that reads the (now cleared) environment
        import importlib
        import producer.config as config_module
        importlib.reload(config_module)
        from producer.config import Settings

        s = Settings()
        assert s.kafka_bootstrap_servers == "localhost:9092"
        assert s.kafka_topic_prefix == "retail"
        assert s.events_per_second == 10
        assert s.log_level == "INFO"

    def test_override_from_env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "mybroker:9092")

        import importlib
        import producer.config as config_module
        importlib.reload(config_module)
        from producer.config import Settings

        s = Settings()
        assert s.kafka_bootstrap_servers == "mybroker:9092"

    def test_events_per_second_from_env(self, monkeypatch):
        monkeypatch.setenv("EVENTS_PER_SECOND", "50")

        import importlib
        import producer.config as config_module
        importlib.reload(config_module)
        from producer.config import Settings

        s = Settings()
        assert s.events_per_second == 50
