from pathlib import Path
import json

import pytest
from lxml import etree

from preservica_modify.common import check_bool, check_nan
from preservica_modify.pres_modify import PreservicaMassMod


def make_instance() -> PreservicaMassMod:
    instance = PreservicaMassMod.__new__(PreservicaMassMod)
    instance.blank_override = False
    instance.xnames = []
    return instance


def test_check_nan_converts_nan_and_nat() -> None:
    assert check_nan("nan") is None
    assert check_nan("NaT") is None
    assert check_nan("value") == "value"


def test_check_bool_truthy_values() -> None:
    assert check_bool("true") is True
    assert check_bool("YES") is True
    assert check_bool("1") is True


def test_check_bool_falsey_values() -> None:
    assert check_bool(None) is False
    assert check_bool("") is False
    assert check_bool("false") is False
    assert check_bool("0") is False


def test_xml_merge_overwrites_existing_text() -> None:
    instance = make_instance()
    xml_a = etree.fromstring("<root><title>old</title></root>")
    xml_b = etree.fromstring("<root><title>new</title></root>")

    merged = instance.xml_merge(xml_a, xml_b)

    assert merged.find("./title").text == "new"


def test_xml_merge_adds_missing_element() -> None:
    instance = make_instance()
    xml_a = etree.fromstring("<root><title>old</title></root>")
    xml_b = etree.fromstring("<root><extra>value</extra></root>")

    merged = instance.xml_merge(xml_a, xml_b)

    assert merged.find("./extra") is not None
    assert merged.find("./extra").text == "value"


def test_xml_merge_blank_override_clears_whitelisted_tag() -> None:
    instance = make_instance()
    instance.blank_override = True
    instance.xnames = ["title"]
    xml_a = etree.fromstring("<root><title>old</title></root>")
    xml_b = etree.fromstring("<root><title/></root>")

    merged = instance.xml_merge(xml_a, xml_b)

    assert merged.find("./title").text is None


def test_xml_merge_blank_override_ignores_non_whitelisted_tag() -> None:
    instance = make_instance()
    instance.blank_override = True
    instance.xnames = ["other"]
    xml_a = etree.fromstring("<root><title>old</title></root>")
    xml_b = etree.fromstring("<root><title/></root>")

    merged = instance.xml_merge(xml_a, xml_b)

    assert merged.find("./title").text == "old"


def test_save_load_and_remove_checkpoint(tmp_path: Path) -> None:
    instance = make_instance()
    instance.input_file = str(tmp_path / "input.csv")

    instance._save_checkpoint("modify", 1, False, "hash")
    loaded = instance._load_checkpoint("modify", [10, 20], "hash")

    assert loaded == (1, None)

    instance._remove_checkpoint("modify")
    assert not (tmp_path / "input.csv_modify_continue.json").exists()


def test_load_checkpoint_rejects_invalid_position(tmp_path: Path) -> None:
    instance = make_instance()
    instance.input_file = str(tmp_path / "bad.csv")
    checkpoint_file = tmp_path / "bad.csv_modify_continue.json"
    checkpoint_file.write_text(json.dumps({
        "position": "not-an-int", "last_ref": None, "in_progress": False,
        "input_hash": None, "dummy": False,
    }), encoding="utf-8")

    with pytest.raises(ValueError, match="Invalid modify checkpoint"):
        instance._load_checkpoint("modify", [0], None)


def test_load_checkpoint_rejects_legacy_token(tmp_path: Path) -> None:
    instance = make_instance()
    instance.input_file = str(tmp_path / "input.csv")
    (tmp_path / "input.csv_continue.txt").write_text("1", encoding="utf-8")

    with pytest.raises(RuntimeError, match="Legacy continue token"):
        instance._load_checkpoint("modify", [0, 1], None)
