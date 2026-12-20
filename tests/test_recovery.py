"""Regression checks for batch permissions."""
import sqlite3

def test_snapshot_allows_group_manifest(tmp_path,monkeypatch):
    from batch import export
    monkeypatch.setattr(export,"DATA",tmp_path)
    def connect():
        db=sqlite3.connect(":memory:")
        db.executescript("CREATE TABLE records(topic,part,offset,id,status); CREATE TABLE decisions(id,payload);")
        return db
    monkeypatch.setattr(export,"connect",connect)
    folder=tmp_path/"batch"
    folder.mkdir(mode=0o755)
    export.snapshot()
    assert folder.stat().st_mode & 0o020
    assert not folder.stat().st_mode & 0o002
