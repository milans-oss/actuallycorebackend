import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("backend_main_metric_scoring", ROOT / "main.py")
main = importlib.util.module_from_spec(spec)
spec.loader.exec_module(main)


def _payload(response):
    return json.loads(response.body.decode("utf-8"))


def _configure(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "WORKSTREAM_DATA_FILE", tmp_path / "workstream_data.json")
    monkeypatch.setattr(main, "_undo_snapshot_before", lambda paths: {})
    monkeypatch.setattr(main, "_undo_snapshot_after", lambda *args, **kwargs: None)
    monkeypatch.setenv("ADMIN_PASSWORD", "secret")
    main._write_workstream_payload(main._default_workstream_payload())


def test_admin_evidence_and_metric_scores_persist_and_export(tmp_path, monkeypatch):
    _configure(tmp_path, monkeypatch)

    evidence = {
        "child_progression": {
            "text": "Repeated Class 10 completion and college transitions are reported.",
            "links": [{"label": "Annual report", "url": "https://example.org/report"}],
        },
        "learning_model": {
            "text": "Level-based remedial groups and monthly assessments are described.",
            "links": [{"label": "Programme page", "url": "https://example.org/programme"}],
        },
        "development_ecosystem": {
            "text": "Residential care includes nutrition, counselling and career guidance.",
            "links": [{"label": "Support page", "url": "https://example.org/support"}],
        },
    }
    updated = _payload(main.workstream_admin_update({
        "password": "secret",
        "pm": "Milan",
        "scoring_reference_url": "https://example.org/scoring-guide",
        "evidence_task_index": 0,
        "metric_evidence": evidence,
    }))
    assert updated["ok"] is True
    assert updated["data"]["scoring_reference_url"] == "https://example.org/scoring-guide"
    assert updated["data"]["pms"]["Milan"]["tasks"][0]["metric_evidence"]["child_progression"]["links"][0]["label"] == "Annual report"

    reasons = {
        "child_progression": "The organisation reports repeated school completion and transitions into college across multiple cohorts, with named progression examples and scholarship support.",
        "learning_model": "The teaching model uses level-based groups, remedial support, regular assessment and individual mentoring rather than relying on one-off workshops or vague claims.",
        "development_ecosystem": "Children receive sustained residential care, nutrition, counselling, sports exposure, career guidance and scholarship support that continues beyond classroom hours.",
    }
    saved = _payload(main.workstream_submit({
        "pm": "Milan",
        "task_index": 0,
        "decision": "4",
        "rank": 4,
        "rank_label": "Strong fit",
        "reason": "Strong overall fit.",
        "metric_scores": {
            key: {"rank": rank, "reason": reasons[key]}
            for key, rank in {
                "child_progression": 4,
                "learning_model": 5,
                "development_ecosystem": 4,
            }.items()
        },
    }))
    assert saved["ok"] is True
    response = saved["data"]["pms"]["Milan"]["responses"]["0"]
    assert response["metric_scores"]["learning_model"]["rank"] == 5
    assert response["metric_scores"]["development_ecosystem"]["reason"].startswith("Children receive")

    exported = main.workstream_export_csv()
    csv_text = exported.body.decode("utf-8")
    assert "child_progression_rank" in csv_text
    assert "learning_model_reason" in csv_text
    assert "development_ecosystem_rank" in csv_text
    assert "The teaching model uses level-based groups" in csv_text
