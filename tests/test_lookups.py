import pandas as pd
import pytest

from preservica_modify.pres_modify import PreservicaMassMod


def make_instance(df: pd.DataFrame) -> PreservicaMassMod:
    instance = PreservicaMassMod.__new__(PreservicaMassMod)
    instance.df = df
    instance.column_headers = list(df.columns.values)
    instance.original_column_headers = list(instance.column_headers)
    instance.column_sensitivity = False
    instance.blank_override = False
    instance.IDENTIFIER_FIELD = "Identifier"
    instance.ARCREF_FIELD = "Archive_Reference"
    instance.ARCREF_CODE = "code"
    instance.ACCREF_FIELD = "Accession_Reference"
    instance.ACCREF_CODE = "accref"
    instance.IDENTIFIER_DEFAULT = "code"
    instance.TITLE_FIELD = "Title"
    instance.DESCRIPTION_FIELD = "Description"
    instance.SECURITY_FIELD = "Security"
    instance.RETENTION_FIELD = "Retention Policy"
    instance.MOVETO_FIELD = "Move to"
    return instance


def test_ident_lookup_defaults() -> None:
    df = pd.DataFrame(
        {
            "Identifier": ["ID-1"],
            "Archive_Reference": ["ARC-1"],
            "Accession_Reference": ["ACC-1"],
        }
    )
    instance = make_instance(df)

    result = instance.ident_lookup(0)

    assert result == {
        "code": "ARC-1",
        "accref": "ACC-1",
    }


def test_ident_lookup_custom_default_key() -> None:
    df = pd.DataFrame(
        {
            "Identifier": ["ID-2"],
            "Identifier:local": ["LOC-2"],
            "Identifier:altref": ["ALT-2"],
            "Archive_Reference": ["ARC-2"],
            "Accession_Reference": ["ACC-2"],
        }
    )
    instance = make_instance(df)

    result = instance.ident_lookup(0, default_key="custom")
    result2 = instance.ident_lookup(0)
    assert result == {
        "custom": "ID-2",
        "code": "ARC-2",
        "altref": "ALT-2",
        "local": "LOC-2",
        "accref": "ACC-2",
    }
    assert result2 == {
        "code": "ARC-2",
        "local": "LOC-2",
        "altref": "ALT-2",
        "accref": "ACC-2",
    }


def test_ident_lookup_no_identifiers() -> None:
    df = pd.DataFrame({"Title": ["No idents"]})
    instance = make_instance(df)

    result = instance.ident_lookup(0)

    assert result is None


def test_ident_lookup_preserves_identifier_type_case(monkeypatch) -> None:
    df = pd.DataFrame({"Identifier:MyType": ["ID-1"]})
    instance = make_instance(df)
    instance.input_file = "input.csv"
    instance.column_sensitivity = True
    instance.date_headers = []
    instance.IDENTIFIER_FIELD = "identifier"
    instance.ARCREF_FIELD = "archive_reference"
    instance.ACCREF_FIELD = "accession_reference"
    monkeypatch.setattr(pd, "read_csv", lambda _: df.copy())

    instance.init_df()

    assert instance.ident_lookup(0) == {"MyType": "ID-1"}


def test_case_insensitive_columns_reject_collisions(monkeypatch) -> None:
    df = pd.DataFrame({"Title": ["one"], "title": ["two"]})
    instance = make_instance(df)
    instance.input_file = "input.csv"
    instance.column_sensitivity = True
    instance.date_headers = []
    monkeypatch.setattr(pd, "read_csv", lambda _: df.copy())

    with pytest.raises(ValueError, match="Column headers contain duplicates"):
        instance.init_df()


def test_pax_lookup_applies_fallbacks_to_all_rows() -> None:
    df = pd.DataFrame({
        "PAX Path": ["package.pax"] * 4,
        "FullName": ["unmarked", "preservation", "access", "both"],
        "Preservation": [False, True, False, True],
        "Access": [False, False, True, True],
    })
    instance = make_instance(df)
    instance.PAX_PATH = "PAX Path"
    instance.FILE_PATH = "FullName"
    instance.PAX_PRES_FIELD = "Preservation"
    instance.PAX_ACCESS_FIELD = "Access"

    expected = ("package.pax", ["unmarked", "preservation", "both"], ["access"])
    for idx in df.index:
        assert instance.pax_lookup(idx) == expected


def test_pax_lookup_uses_access_files_when_no_preservation_files() -> None:
    df = pd.DataFrame({
        "PAX Path": ["package.pax"],
        "FullName": ["access"],
        "Preservation": [False],
        "Access": [True],
    })
    instance = make_instance(df)
    instance.PAX_PATH = "PAX Path"
    instance.FILE_PATH = "FullName"
    instance.PAX_PRES_FIELD = "Preservation"
    instance.PAX_ACCESS_FIELD = "Access"

    assert instance.pax_lookup(0) == ("package.pax", ["access"], None)


def test_xip_lookup_uses_enabled_flags() -> None:
    df = pd.DataFrame(
        {
            "Title": ["New Title"],
            "Description": ["New Description"],
            "Security": ["internal"],
        }
    )
    instance = make_instance(df)
    instance.title_flag = True
    instance.description_flag = True
    instance.security_flag = True

    title, description, security = instance.xip_lookup(0)

    assert title == "New Title"
    assert description == "New Description"
    assert security == "internal"


def test_xip_lookup_returns_none_when_flags_disabled() -> None:
    df = pd.DataFrame({"Title": ["A"], "Description": ["B"], "Security": ["C"]})
    instance = make_instance(df)
    instance.title_flag = False
    instance.description_flag = False
    instance.security_flag = False

    title, description, security = instance.xip_lookup(0)

    assert title is None
    assert description is None
    assert security is None


def test_retention_lookup_returns_policy_when_flag_enabled() -> None:
    df = pd.DataFrame({"Retention Policy": ["Keep7"]})
    instance = make_instance(df)
    instance.retention_flag = True

    value = instance.retention_lookup(0)

    assert value == "Keep7"


def test_retention_lookup_returns_none_when_flag_disabled() -> None:
    df = pd.DataFrame({"Retention Policy": ["Keep7"]})
    instance = make_instance(df)
    instance.retention_flag = False

    value = instance.retention_lookup(0)

    assert value is None


def test_xip_lookup_raises_runtime_error_without_dataframe() -> None:
    instance = PreservicaMassMod.__new__(PreservicaMassMod)
    instance.title_flag = True
    instance.description_flag = False
    instance.security_flag = False
    instance.TITLE_FIELD = "Title"

    try:
        instance.xip_lookup(0)
    except RuntimeError:
        pass
    else:
        raise AssertionError("Expected RuntimeError when dataframe is not initialized")
