import pandas as pd
import pytest

from preservica_modify.pres_modify import PreservicaMassMod


def make_instance(df: pd.DataFrame) -> PreservicaMassMod:
    instance = PreservicaMassMod.__new__(PreservicaMassMod)
    instance.df = df
    instance.column_headers = list(df.columns.values)
    instance.blank_override = False
    instance.TITLE_FIELD = "Title"
    instance.DESCRIPTION_FIELD = "Description"
    instance.SECURITY_FIELD = "Security"
    instance.RETENTION_FIELD = "Retention Policy"
    instance.MOVETO_FIELD = "Move to"
    instance.DELETE_METADATA_FIELD = "Delete Metadata"
    instance.DELETE_ALL_METADATA_FIELD = "Delete All Metadata"
    return instance


def test_set_input_flags_from_headers() -> None:
    df = pd.DataFrame(
        {
            "Title": ["A"],
            "Description": ["B"],
            "Security": ["open"],
            "Retention Policy": ["Keep7"],
            "Move to": ["dest"],
        }
    )
    instance = make_instance(df)

    instance._set_input_flags()

    assert instance.title_flag is True
    assert instance.description_flag is True
    assert instance.security_flag is True
    assert instance.retention_flag is True
    assert instance.move_flag is True


@pytest.mark.parametrize("column_sensitivity", [False, True])
def test_init_df_parses_mixed_offsets_and_normalizes_date_headers(monkeypatch, column_sensitivity) -> None:
    df = pd.DataFrame({
        "Created": ["2024-01-02T03:04:05+00:00", "2024-07-02T03:04:05+01:00"],
        "Update Notes": ["Hello", "World"],
    })
    instance = make_instance(df)
    instance.input_file = "input.csv"
    instance.column_sensitivity = column_sensitivity
    instance.date_headers = ["Created"]
    monkeypatch.setattr(pd, "read_csv", lambda _: df.copy())

    instance.init_df()

    date_column = "created" if column_sensitivity else "Created"
    notes_column = "update notes" if column_sensitivity else "Update Notes"
    assert [value.isoformat() for value in instance.df[date_column]] == [
        "2024-01-02T03:04:05+00:00",
        "2024-07-02T03:04:05+01:00",
    ]
    assert instance.df[notes_column].tolist() == ["Hello", "World"]