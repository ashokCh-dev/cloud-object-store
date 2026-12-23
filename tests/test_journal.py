"""Moving from one controller to several (controller/app/journal.py, db.py)."""
from app import db
from app.raft import Raft


class Vote:
    def __init__(self):
        self.state = (0, None, False)

    def load(self):
        return self.state

    def save(self, *state):
        self.state = state


def test_the_database_of_a_single_controller_becomes_the_first_entry(tmp_path):
    path = str(tmp_path / "meta.db")
    db.init(path)
    cluster = db.cluster_id()
    db.close()
    db.open_(path, shared=True)
    try:
        assert db.journal.last == (1, 0) and db.journal.base == 1
        db.journal.lead(1)
        db.bootstrap()
        assert db.cluster_id() == cluster, "the workers still belong to it"
        last = db.journal.last
        db.close()
        db.open_(path, shared=True)
        assert db.journal.last == last, "only the first time"
    finally:
        db.close()


def test_terms_go_on_from_a_restored_database(tmp_path):
    """The votes are not in a backup. Elections must still use higher terms than those in the log."""
    db.open_(str(tmp_path / "meta.db"), shared=True)
    try:
        db.journal.lead(7)
        assert Raft("c1", ["c1", "c2", "c3"], db.journal, Vote(), 0.0).term == 7
    finally:
        db.close()
