import pytest

from preservica_modify.pres_modify import EntityType, PreservicaMassMod


class DummyEntity:
    def __init__(self, reference: str, entity_type):
        self.reference = reference
        self.entity_type = entity_type


def make_instance() -> PreservicaMassMod:
    instance = PreservicaMassMod.__new__(PreservicaMassMod)
    instance.ENTITY_REF = "Entity Ref"
    instance.DOCUMENT_TYPE = "Document type"
    instance.disable_continue = True
    instance.show_progress = False
    instance.input_file = "input.csv"
    return instance


def test_process_rows_calls_row_handler_for_valid_entity_only() -> None:
    instance = make_instance()

    data_dict = {
        0: {"Entity Ref": "R1", "Document type": "SO"},
        1: {"Entity Ref": None, "Document type": "SO"},
        2: {"Entity Ref": "R2", "Document type": "SO"},
    }

    def fake_fetch(ref, doc_type):
        if ref == "R1":
            return DummyEntity(ref, EntityType.FOLDER)
        return None

    calls = []
    instance._process_fetch_ent = fake_fetch
    instance._process_row_ent = lambda ent, idx: calls.append((idx, ent.reference))

    instance._process_rows(data_dict)

    assert calls == [(0, "R1")]


def test_process_rows_raises_for_missing_row_dict() -> None:
    instance = make_instance()
    data_dict = {0: None}
    try:
        instance._process_rows(data_dict)
    except ValueError:
        pass
    else:
        raise AssertionError("Expected ValueError when row data is missing")


def test_process_rows_keeps_in_progress_checkpoint_on_keyboard_interrupt(tmp_path) -> None:
    instance = make_instance()
    instance.disable_continue = False
    input_file = tmp_path / "input.csv"
    input_file.write_text("input", encoding="utf-8")
    instance.input_file = str(input_file)

    data_dict = {0: {"Entity Ref": "R1", "Document type": "SO"}}

    def fake_fetch(_ref, _doc_type):
        raise KeyboardInterrupt()

    instance._process_fetch_ent = fake_fetch

    with pytest.raises(KeyboardInterrupt):
        instance._process_rows(data_dict)

    with pytest.raises(RuntimeError, match="may have been partially processed"):
        instance._load_checkpoint("modify", [0], instance._input_hash())


def test_process_rows_resumes_from_checkpoint_position(tmp_path) -> None:
    instance = make_instance()
    instance.disable_continue = False
    input_file = tmp_path / "input.csv"
    input_file.write_text("input", encoding="utf-8")
    instance.input_file = str(input_file)
    instance._save_checkpoint("modify", 1, False, instance._input_hash())
    calls = []
    instance._process_fetch_ent = lambda ref, doc_type: DummyEntity(ref, EntityType.FOLDER)
    instance._process_row_ent = lambda ent, idx: calls.append((idx, ent.reference))

    instance._process_rows({
        10: {"Entity Ref": "R1", "Document type": "SO"},
        20: {"Entity Ref": "R2", "Document type": "SO"},
    })

    assert calls == [(20, "R2")]
    assert instance._load_checkpoint("modify", [10, 20], instance._input_hash()) == (2, None)


def test_process_rows_passes_none_doc_type_to_fetch_when_missing() -> None:
    instance = make_instance()

    data_dict = {0: {"Entity Ref": "R1", "Document type": None}}
    captured = []

    def fake_fetch(ref, doc_type):
        captured.append((ref, doc_type))
        return None

    instance._process_fetch_ent = fake_fetch
    instance._process_row_ent = lambda *args, **kwargs: None

    instance._process_rows(data_dict)

    assert captured == [("R1", None)]


def test_process_rows_preserves_errors_before_first_row(tmp_path) -> None:
    instance = make_instance()
    instance.disable_continue = False
    instance.input_file = str(tmp_path / "missing.csv")

    with pytest.raises(FileNotFoundError, match="missing.csv"):
        instance._process_rows({0: {"Entity Ref": "R1"}})
