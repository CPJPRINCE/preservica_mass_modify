from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
from lxml import etree

import preservica_modify.pres_upload as upload_module
import preservica_modify.uploadcli as uploadcli
from preservica_modify.pres_upload import PreservicaMassUpload, _asset_package_options


@pytest.fixture
def uploader(tmp_path):
    input_file = tmp_path / "input.csv"
    input_file.write_text("input", encoding="utf-8")
    instance = PreservicaMassUpload(
        str(input_file), metadata_dir=str(tmp_path), timeout=0, disable_continue=True
    )
    instance.entity = Mock()
    instance.upload = Mock()
    instance.show_progress = False
    instance.retention_flag = False
    return instance


def test_upload_main_retains_metadata_templates(uploader):
    uploader.metadata_flag = "exact"
    uploader.column_headers = ["Upload Ref", "Upload type"]
    uploader.df = pd.DataFrame({"Upload Ref": ["R1"], "Upload type": ["SO"]})
    uploader.init_df = Mock()
    uploader._set_input_flags = Mock()
    uploader.login_preservica = Mock()
    xml_files = [{"template": "example"}]
    uploader.init_generate_descriptive_metadata = Mock(return_value=xml_files)
    uploader._process_rows = Mock()

    uploader.main()

    assert uploader.xml_files is xml_files
    uploader._process_rows.assert_called_once_with(
        {0: {"Upload Ref": "R1", "Upload type": "SO"}}
    )


def test_upload_parse_config_sets_archive_identifier_code(uploader, tmp_path):
    options = tmp_path / "upload.properties"
    options.write_text("[upload options]\nARCREF_CODE=archive\n", encoding="utf-8")
    uploader.parse_config(str(options))
    uploader.df = pd.DataFrame({"Archive_Reference": ["ARC-1"]})
    uploader.column_headers = list(uploader.df.columns)
    uploader.original_column_headers = list(uploader.column_headers)

    assert uploader.ident_lookup(0) == {"archive": "ARC-1"}


def test_package_options_serialize_metadata_and_skip_blank_identifiers():
    xml = etree.ElementTree(etree.fromstring("<record><title>Test</title></record>"))

    options = _asset_package_options(
        "Title", None, None, {"number": 123, "blank": None},
        {"urn:xml": xml, "urn:path": "template.xml", "urn:paths": ["one.xml"]},
    )

    assert options == {
        "Title": "Title",
        "Identifiers": {"number": "123"},
        "Asset_Metadata": {
            "urn:xml": "<record><title>Test</title></record>",
            "urn:path": "template.xml",
            "urn:paths": ["one.xml"],
        },
    }


def test_package_options_reject_invalid_metadata():
    with pytest.raises(TypeError, match="Unsupported metadata value"):
        _asset_package_options("Title", None, None, None, {"urn:bad": [123]})


def test_so_create_applies_metadata_and_retention(uploader):
    folder = SimpleNamespace(reference="new-folder")
    uploader.entity.create_folder.return_value = folder
    uploader.ident_update = Mock()
    uploader.retention_update = Mock()
    uploader.xml_update = Mock()
    xml = etree.ElementTree(etree.Element("record"))

    result = uploader.so_create(
        "parent", "Title", "Description", "open", {"code": "123"},
        {"urn:test": xml}, "Keep",
    )

    assert result is folder
    uploader.entity.create_folder.assert_called_once_with(
        title="Title", description="Description", security_tag="open", parent="parent"
    )
    uploader.ident_update.assert_called_once_with(folder, {"code": "123"})
    uploader.retention_update.assert_called_once_with(folder, "Keep")
    uploader.xml_update.assert_called_once_with(folder, "urn:test", xml)


def test_pa_create_uses_folder_and_respects_dummy_mode(uploader):
    parent = object()
    asset = object()
    uploader.entity.folder.return_value = parent
    uploader.entity.add_physical_asset.return_value = asset
    uploader.ident_update = Mock()

    assert uploader.pa_create("parent", "Title", ident_dict={"code": "x"}) is asset
    uploader.entity.add_physical_asset.assert_called_once_with(
        title="Title", description="", parent=parent
    )
    uploader.ident_update.assert_called_once_with(asset, {"code": "x"})
    uploader.dummy_flag = True
    assert uploader.pa_create("parent", "Other") is None
    assert uploader.entity.add_physical_asset.call_count == 1


def test_pa_create_includes_security_tag_when_provided(uploader):
    parent = object()
    asset = object()
    uploader.entity.folder.return_value = parent
    uploader.entity.add_physical_asset.return_value = asset

    result = uploader.pa_create("parent", "Title", security="closed")

    assert result is asset
    uploader.entity.add_physical_asset.assert_called_once_with(
        title="Title", description="", security_tag="closed", parent=parent
    )


def test_so_create_omits_security_tag_when_none(uploader):
    folder = SimpleNamespace(reference="new-folder")
    uploader.entity.create_folder.return_value = folder
    uploader.ident_update = Mock()

    result = uploader.so_create("parent", "Title", security=None)

    assert result is folder
    uploader.entity.create_folder.assert_called_once_with(
        title="Title", description="", parent="parent"
    )


def test_io_upload_packages_file_and_applies_retention(uploader, tmp_path, monkeypatch):
    source = tmp_path / "file.txt"
    source.write_text("content", encoding="utf-8")
    uploader.df = pd.DataFrame({"FullName": [str(source)]})
    uploader.column_headers = list(uploader.df.columns)
    uploader.retention_flag = True
    uploader.retention_update = Mock()
    package = Mock(return_value="package.zip")
    monkeypatch.setattr(upload_module, "simple_asset_package", package)
    monkeypatch.setattr(upload_module, "upload_progress", lambda *args: nullcontext(None))
    uploaded = object()
    uploader.upload.upload_zip_package.return_value = uploaded

    result = uploader.io_upload(0, "parent", "Title", security="closed", retention_policy="Keep")

    assert result == "parent"
    package.assert_called_once_with(
        preservation_file=str(source), parent_folder="parent", Title="Title", SecurityTag="closed"
    )
    uploader.upload.upload_zip_package.assert_called_once_with(
        "package.zip", folder="parent", callback=None
    )
    uploader.retention_update.assert_called_once_with(uploaded, "Keep")


def test_io_upload_existing_zip_is_not_repackaged(uploader, tmp_path, monkeypatch):
    archive = tmp_path / "package.zip"
    archive.write_bytes(b"package")
    uploader.df = pd.DataFrame({"FullName": [str(archive)]})
    uploader.column_headers = list(uploader.df.columns)
    package = Mock()
    monkeypatch.setattr(upload_module, "simple_asset_package", package)
    monkeypatch.setattr(upload_module, "upload_progress", lambda *args: nullcontext(None))

    uploader.io_upload(0, "parent", "Title")

    package.assert_not_called()
    uploader.upload.upload_zip_package.assert_called_once_with(
        str(archive), folder="parent", callback=None
    )


def test_io_upload_dummy_does_not_package_or_upload(uploader, tmp_path, monkeypatch):
    source = tmp_path / "file.txt"
    source.write_text("content", encoding="utf-8")
    uploader.df = pd.DataFrame({"FullName": [str(source)]})
    uploader.column_headers = list(uploader.df.columns)
    uploader.dummy_flag = True
    package = Mock()
    monkeypatch.setattr(upload_module, "simple_asset_package", package)

    assert uploader.io_upload(0, "parent", "Title") is None
    package.assert_not_called()
    uploader.upload.upload_zip_package.assert_not_called()


def test_io_upload_rejects_failed_package_creation(uploader, tmp_path, monkeypatch):
    source = tmp_path / "file.txt"
    source.write_text("content", encoding="utf-8")
    uploader.df = pd.DataFrame({"FullName": [str(source)]})
    uploader.column_headers = list(uploader.df.columns)
    monkeypatch.setattr(upload_module, "simple_asset_package", Mock(return_value=None))

    with pytest.raises(RuntimeError, match="Failed to create simple asset package"):
        uploader.io_upload(0, "parent", "Title")
    uploader.upload.upload_zip_package.assert_not_called()


def test_so_upload_packages_only_files_in_directory(uploader, tmp_path, monkeypatch):
    folder = tmp_path / "source"
    folder.mkdir()
    source = folder / "file.txt"
    source.write_text("content", encoding="utf-8")
    (folder / "nested").mkdir()
    uploader.df = pd.DataFrame({"FullName": [str(folder)]})
    uploader.column_headers = list(uploader.df.columns)
    package = Mock(return_value="package.zip")
    monkeypatch.setattr(upload_module, "complex_asset_package", package)
    monkeypatch.setattr(upload_module, "upload_progress", lambda *args: nullcontext(None))

    uploader.so_upload(0, "parent", "Title")

    package.assert_called_once_with(
        preservation_files_list=[str(source)], parent_folder="parent", Title="Title"
    )
    uploader.upload.upload_zip_package.assert_called_once_with(
        "package.zip", folder="parent", callback=None
    )


def test_so_crawl_invokes_filesystem_crawler(uploader, tmp_path):
    uploader.df = pd.DataFrame({"FullName": [str(tmp_path)]})
    uploader.column_headers = list(uploader.df.columns)

    assert uploader.so_crawl(0, "parent", "Title") == "parent"
    uploader.upload.crawl_filesystem.assert_called_once_with(
        str(tmp_path), bucket_name=None, preservica_parent="parent", callback=True
    )


def test_pax_create_packages_preservation_files(uploader, monkeypatch):
    uploader.pax_lookup = Mock(return_value=("example.pax", ["file.txt"], []))
    package = Mock(return_value="example.pax")
    monkeypatch.setattr(upload_module, "complex_asset_package", package)

    assert uploader.pax_create(0, "Title") == "example.pax"
    package.assert_called_once_with(
        preservation_files_list=["file.txt"], access_files_list=None, io_name="example.pax",
        export_folder=".", Title="Title",
    )


def test_process_upload_row_routes_metadata_to_io_upload(uploader):
    uploader.df = pd.DataFrame({
        "Title": ["Title"], "Description": ["Description"], "Security": ["closed"],
        "Identifier": ["identifier"], "Retention Policy": ["Keep"],
    })
    uploader.column_headers = list(uploader.df.columns)
    uploader.original_column_headers = list(uploader.column_headers)
    uploader._set_input_flags()
    uploader.metadata_flag = "exact"
    uploader.xml_files = [{"template": "example"}]
    xml = etree.ElementTree(etree.Element("record"))
    uploader.generate_descriptive_metadata = Mock(return_value=[{"urn:test": xml}])
    uploader.io_upload = Mock(return_value="parent")

    result = uploader._process_upload_row(0, "parent", "IO-Upload")

    assert result == "parent"
    uploader.generate_descriptive_metadata.assert_called_once_with(0, uploader.xml_files)
    uploader.io_upload.assert_called_once_with(
        0, "parent", "Title", "Description", "closed", {"code": "identifier"},
        {"urn:test": xml}, "Keep",
    )


def test_process_rows_uses_created_so_as_parent(uploader):
    uploader._process_upload_row = Mock(side_effect=[SimpleNamespace(reference="new-so"), None, None])
    data = {
        0: {"Upload Ref": "parent", "Upload type": "SO-Create"},
        1: {"Upload Ref": "Use Parent", "Upload type": "IO-Upload"},
        2: {"Upload Ref": None, "Upload type": "IO-Upload"},
    }

    uploader._process_rows(data)

    assert uploader._process_upload_row.call_args_list == [
        ((0, "parent", "SO-Create"),),
        ((1, "new-so", "IO-Upload"),),
        ((2, "new-so", "IO-Upload"),),
    ]


def test_process_rows_rejects_missing_parent(uploader):
    uploader._process_upload_row = Mock()

    with pytest.raises(ValueError, match="No previously created SO"):
        uploader._process_rows({0: {"Upload Ref": None, "Upload type": "IO-Upload"}})
    uploader._process_upload_row.assert_not_called()


def test_upload_checkpoint_resumes_with_last_created_parent(uploader):
    uploader.disable_continue = False
    input_hash = uploader._input_hash()
    uploader._save_checkpoint("upload", 1, False, input_hash, "new-so")
    uploader._process_upload_row = Mock()
    data = {
        0: {"Upload Ref": "parent", "Upload type": "SO-Create"},
        1: {"Upload Ref": "Use Parent", "Upload type": "IO-Upload"},
    }

    uploader._process_rows(data)

    uploader._process_upload_row.assert_called_once_with(1, "new-so", "IO-Upload")
    assert uploader._load_checkpoint("upload", [0, 1], input_hash) == (2, "new-so")


def test_upload_interruption_keeps_in_progress_checkpoint(uploader):
    uploader.disable_continue = False
    uploader._process_upload_row = Mock(side_effect=KeyboardInterrupt)
    data = {0: {"Upload Ref": "parent", "Upload type": "IO-Upload"}}

    with pytest.raises(KeyboardInterrupt):
        uploader._process_rows(data)
    with pytest.raises(RuntimeError, match="may have been partially processed"):
        uploader._load_checkpoint("upload", [0], uploader._input_hash())


def test_so_creation_without_reference_keeps_in_progress_checkpoint(uploader):
    uploader.disable_continue = False
    uploader._process_upload_row = Mock(return_value=None)
    data = {0: {"Upload Ref": "parent", "Upload type": "SO-Create"}}

    with pytest.raises(ValueError, match="returned no folder reference"):
        uploader._process_rows(data)
    with pytest.raises(RuntimeError, match="may have been partially processed"):
        uploader._load_checkpoint("upload", [0], uploader._input_hash())


def test_upload_cli_passes_options_to_upload_class(tmp_path, monkeypatch):
    input_file = tmp_path / "input.csv"
    input_file.write_text("input", encoding="utf-8")
    fake = Mock()
    constructor = Mock(return_value=fake)
    monkeypatch.setattr(uploadcli, "PreservicaMassUpload", constructor)
    args = uploadcli.create_parser().parse_args([
        str(input_file), "-u", "user", "-s", "example.com",
        "-mdir", str(tmp_path), "--dummy", "--timeout", "0",
    ])

    uploadcli.run_cli(args)

    assert constructor.call_args.kwargs["input_file"] == str(input_file)
    assert constructor.call_args.kwargs["dummy"] is True
    assert constructor.call_args.kwargs["timeout"] == 0
    fake.main.assert_called_once_with()
