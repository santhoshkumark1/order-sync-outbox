from order_sync.demo import main


def test_demo_runs_end_to_end(capsys, monkeypatch, tmp_path):
    monkeypatch.setenv("ORDER_SYNC_DATA_DIR", str(tmp_path))
    assert main() == 0
    out = capsys.readouterr().out
    assert "MISMATCHES FOUND" in out
    assert "duplicate" in out
