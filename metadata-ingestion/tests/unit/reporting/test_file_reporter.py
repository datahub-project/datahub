import json
from unittest.mock import Mock

import pytest

from datahub.ingestion.reporting.file_reporter import FileReporter, FileReporterConfig
from datahub.ingestion.run.pipeline import Pipeline
from datahub.masking.secret_registry import SecretRegistry


def _write_report(tmp_path, report):
    out_file = tmp_path / "report.json"
    reporter = FileReporter(FileReporterConfig(filename=str(out_file)))
    reporter.on_completion(status="SUCCESS", report=report, ctx=Mock())
    return out_file.read_text()


def test_report_is_written_masked(tmp_path):
    SecretRegistry.reset_instance()
    SecretRegistry.get_instance().register_secret("DB_PASS", "hunter2secret")

    content = _write_report(
        tmp_path,
        {"source": {"failures": ["connect failed for pw=hunter2secret"]}},
    )

    assert "hunter2secret" not in content
    assert "***REDACTED:DB_PASS***" in content
    SecretRegistry.reset_instance()


def test_report_without_secrets_written_verbatim(tmp_path):
    SecretRegistry.reset_instance()
    report = {"source": {"events_produced": 200}, "cli": {"version": "1.0"}}

    content = _write_report(tmp_path, report)

    assert json.loads(content) == report
    SecretRegistry.reset_instance()


def test_secret_with_quotes_masked_despite_json_escaping(tmp_path):
    SecretRegistry.reset_instance()
    secret = 'pä"ssword123'
    SecretRegistry.get_instance().register_secret("DB_PASS", secret)

    content = _write_report(tmp_path, {"failures": [f"auth failed for {secret}"]})

    assert secret not in content
    assert json.dumps(secret)[1:-1] not in content
    assert "***REDACTED:DB_PASS***" in content
    assert json.loads(content) == {
        "failures": ["auth failed for ***REDACTED:DB_PASS***"]
    }
    SecretRegistry.reset_instance()


def test_flag_disables_report_masking(tmp_path, monkeypatch):
    monkeypatch.setenv("DATAHUB_DISABLE_SECRET_MASKING", "true")
    SecretRegistry.reset_instance()
    SecretRegistry.get_instance().register_secret("DB_PASS", "hunter2secret")

    content = _write_report(tmp_path, {"failures": ["pw=hunter2secret"]})

    assert json.loads(content) == {"failures": ["pw=hunter2secret"]}
    SecretRegistry.reset_instance()


# These sinks override close(), which is what triggers the final report.
@pytest.mark.parametrize("sink_type", ["file", "datahub-lite"])
def test_pipeline_writes_report_when_sink_closes(tmp_path, sink_type):
    source_file = tmp_path / "source.json"
    source_file.write_text("[]")
    report_file = tmp_path / "report.json"
    sink_configs = {
        "file": {"filename": str(tmp_path / "out.json")},
        "datahub-lite": {
            "type": "sqlite",
            "config": {"file": str(tmp_path / "lite.db")},
        },
    }

    pipeline = Pipeline.create(
        {
            "source": {"type": "file", "config": {"path": str(source_file)}},
            "sink": {"type": sink_type, "config": sink_configs[sink_type]},
        },
        report_to=str(report_file),
    )
    pipeline.run()
    pipeline.raise_from_status()

    report = json.loads(report_file.read_text())
    assert report["source"]["type"] == "file"
    assert report["sink"]["type"] == sink_type
