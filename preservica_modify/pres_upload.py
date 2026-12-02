"""
Upload Module for Preservica Mass Modify

Author: Christopher Prince
license: Apache License 2.0"
"""

import configparser
import logging
import os
import time
from collections.abc import Hashable
from typing import Any, cast

from lxml import etree
from pyPreservica.uploadAPI import complex_asset_package, simple_asset_package

from preservica_modify.auth import PreservicaAuth
from preservica_modify.common import check_nan
from preservica_modify.continuetokens import ContinueTokenHandler
from preservica_modify.data_retrieve import DataRetrieve
from preservica_modify.dataframes import DataFrameHandler
from preservica_modify.desc_metadata import DescriptiveMetadataHandler
from preservica_modify.lookups import LookupMixin
from preservica_modify.progress import row_progress, upload_progress
from preservica_modify.updates import UpdatesMixin

logger = logging.getLogger(__name__)


def _asset_package_options(
    title: str,
    description: str | None,
    security: str | None,
    ident_dict: dict | None,
    xml_data: dict | None,
) -> dict[str, Any]:
    options: dict[str, Any] = {"Title": title}
    if description is not None:
        options["Description"] = description
    if security is not None:
        options["SecurityTag"] = security
    if ident_dict is not None:
        options["Identifiers"] = {
            key: str(value) for key, value in ident_dict.items() if value is not None
        }
    if xml_data is not None:
        metadata = {}
        for ns, xml in xml_data.items():
            if isinstance(xml, (etree._Element, etree._ElementTree)):
                metadata[ns] = etree.tostring(xml, encoding="unicode")
            elif isinstance(xml, str) or (
                isinstance(xml, list) and all(isinstance(path, str) for path in xml)
            ):
                metadata[ns] = xml
            else:
                raise TypeError(
                    f"Unsupported metadata value for schema {ns!r}: {type(xml).__name__}"
                )
        options["Asset_Metadata"] = metadata
    return options


class PreservicaMassUpload(
    PreservicaAuth,
    ContinueTokenHandler,
    DataFrameHandler,
    DescriptiveMetadataHandler,
    UpdatesMixin,
    LookupMixin,
    DataRetrieve,
):
    """
    Mass Uploader for Preservica
    """

    def __init__(
        self,
        input_file: str,
        metadata_dir: str = os.path.join(os.path.dirname(__file__), "metadata"),
        metadata: str | None = None,
        dummy: bool = False,
        username: str | None = None,
        password: str | None = None,
        manager_username: str | None = None,
        manager_password: str | None = None,
        server: str | None = None,
        tenant: str | None = None,
        credentials: str = os.path.join(os.getcwd(), "credentials.properties"),
        use_keyring: bool = False,
        keyring_service: str = "preservica_modify",
        save_password_to_keyring: bool = False,
        disable_continue: bool = False,
        column_sensitivity: bool = False,
        options_file: str = os.path.join(
            os.path.dirname(__file__), "options", "options.properties"
        ),
        verify_upload_ref: bool = False,
        use_parent_of_asset: bool = False,
        date_headers: list[str] | None = None,
        timeout: int = 1,
        checkpoint_hash: bool = True,
        show_progress: bool = False,
    ):

        self.metadata_dir = metadata_dir
        self.metadata_flag = metadata
        self.dummy_flag = dummy

        if credentials is not None:
            if os.path.isfile(credentials):
                self.credentials_file = credentials
            else:
                self.credentials_file = None
        else:
            self.credentials_file = None

        self.input_file = input_file

        self.username = username
        self.password = password
        self.server = server
        self.tenant = tenant
        self.manager_username = manager_username
        self.manager_password = manager_password

        self.use_keyring = use_keyring
        self.keyring_service = keyring_service
        self.save_password_to_keyring = save_password_to_keyring

        self.disable_continue = disable_continue
        self.checkpoint_hash = checkpoint_hash
        self.show_progress = show_progress
        self.column_sensitivity = column_sensitivity
        self.date_headers = date_headers if date_headers is not None else []

        if options_file is None:
            options_file = os.path.join(
                os.path.dirname(__file__), "options", "upload options.properties"
            )
        self.parse_config(
            options_file=os.path.abspath(options_file),
            column_sensitivity=self.column_sensitivity,
        )

        self.xnames: list[str] = []

        self.use_parent_of_asset = use_parent_of_asset
        self.verify_upload_ref = verify_upload_ref
        self.TIMEOUT = timeout

        self.blank_override = False  # not used in uploads

    def parse_config(self, options_file: str, column_sensitivity: bool = False) -> None:
        config = configparser.ConfigParser()
        read_config = config.read(options_file, encoding="utf-8")
        if not read_config:
            logger.warning(
                "Upload Options file not found or not readable: %s. Using defaults.",
                options_file,
            )

        section = config["upload options"] if "upload options" in config else {}

        #        self.ENTITY_REF=section.get('ENTITY_REF', 'Entity Ref')
        #        self.DOCUMENT_TYPE=section.get('DOCUMENT_TYPE', 'Document type')

        def column_check(key: str, default: str) -> str:
            return section.get(key, default).lower() if column_sensitivity else section.get(key, default)

        self.UPLOAD_REF = column_check(
            "UPLOAD_REF", "Entity Ref" if "Entity Ref" in section else "Upload Ref"
        )
        self.UPLOAD_TYPE = column_check(
            "UPLOAD_TYPE",
            "Document type" if "Document type" in section else "Upload type",
        )
        self.TITLE_FIELD = column_check("TITLE_FIELD", "Title")
        self.DESCRIPTION_FIELD = column_check("DESCRIPTION_FIELD", "Description")
        self.SECURITY_FIELD = column_check("SECURITY_FIELD", "Security")
        self.RETENTION_FIELD = column_check("RETENTION_FIELD", "Retention Policy")
        self.IDENTIFIER_FIELD = column_check("IDENTIFIER_FIELD", "Identifier")
        self.FILE_PATH = column_check("FILE_PATH", "FullName")

        self.UPLOAD_TYPE_FIELD = column_check("UPLOAD_TYPE_FIELD", "Upload type")
        self.PAX_PRES_FIELD = column_check("PAX_PRES_FIELD", "Preservation")
        self.PAX_ACCESS_FIELD = column_check("PAX_ACCESS_FIELD", "Access")
        self.PAX_PATH = column_check("PAX_PATH", "PAX Path")
        self.ARCREF_FIELD = column_check("ARCREF_FIELD", "Archive_Reference")
        self.ACCREF_FIELD = column_check("ACCREF_FIELD", "Accession_Reference")

        # Not used in Upload Program - prevents AttributeError
        self.MOVETO_FIELD = column_check("MOVETO_FIELD", "")
        self.DELETE_METADATA_FIELD = column_check("DELETE_METADATA_FIELD", "")
        self.DELETE_ALL_METADATA_FIELD = column_check("DELETE_ALL_METADATA_FIELD", "")

        # Do not lowercase
        self.IDENTIFIER_DEFAULT = section.get("IDENTIFIER_DEFAULT", "code")
        self.ARCREF_CODE = section.get("ARCREF_CODE", "code")
        self.ACCREF_CODE = section.get("ACCREF_CODE", "accref")


        logger.debug("Configuration loaded: %s", section)

    def pax_create(
        self,
        idx: Hashable,
        title: str,
        description: str | None = None,
        security: str | None = None,
        ident_dict: dict | None = None,
        xml_data: dict | None = None,
    ):
        if idx is not None:
            result = self.pax_lookup(idx)
            if result is None:
                logger.warning("PAX lookup returned None for index %s", idx)
                return None
            pax_path, pax_preservation, pax_access = result
        else:
            logger.warning("Index is None, skipping PAX creation for this entry")
            return None
        if pax_preservation is None:
            logger.warning(
                "No preservation or access files found for PAX at index %s, skipping creation...",
                idx,
            )
            return None
        file_name = os.path.basename(str(pax_path)).split(".")[0] + ".pax"
        logger.info("Creating new PAX at index %s with file name %s", idx, file_name)
        logger.debug(
            "PAX creation parameters - idx: %s, title: %s, description: %s, security: %s, ident_dict: %s, xml_data: %s",
            idx,
            title,
            description,
            security,
            ident_dict,
            xml_data,
        )

        export_folder = os.path.dirname(str(pax_path)) or os.curdir
        
        if self.dummy_flag is False:

            # Need to Modify PyPreservica to allow use without parent_folder.

            new_pax = complex_asset_package(
                preservation_files_list=pax_preservation if pax_preservation else None,
                access_files_list=pax_access if pax_access else None,
                io_name=file_name,
                export_folder=export_folder,
                **_asset_package_options(
                    title, description, security, ident_dict, xml_data
                ),
            )
            logger.info("Created new PAX: %s", file_name)
        else:
            new_pax = None
        return new_pax

    def so_create(
        self,
        upload_folder: str,
        title: str,
        description: str | None = None,
        security: str | None = None,
        ident_dict: dict | None = None,
        xml_data: dict | None = None,
        retention_policy: str | None = None,
    ):
        if description is None:
            description = ""
        logger.info("Creating new SO in folder %s with title %s", upload_folder, title)
        logger.debug(
            "SO creation parameters - title: %s, description: %s, security: %s, upload_folder: %s",
            title,
            description,
            security,
            upload_folder,
        )
        if self.dummy_flag is False:
            time.sleep(self.TIMEOUT)
            folder_kwargs = {
                "title": title,
                "description": description,
                "parent": upload_folder,
            }
            if security:
                folder_kwargs["security_tag"] = security
            new_folder = self.entity.create_folder(**folder_kwargs)
            self.ident_update(new_folder, ident_dict)
            if retention_policy is not None:
                self.retention_update(new_folder, retention_policy)
            if xml_data is not None:
                for ns, new_xml in xml_data.items():
                    self.xml_update(new_folder, ns, new_xml)
        else:
            new_folder = None
        return new_folder

    def pa_create(
        self,
        upload_folder: str,
        title: str,
        description: str | None = None,
        security: str | None = None,
        ident_dict: dict | None = None,
        xml_data: dict | None = None,
        retention_policy: str | None = None,
    ):
        if description is None:
            description = ""
        logger.info("Creating new PA in folder %s with title %s", upload_folder, title)
        logger.debug(
            "PA creation parameters - title: %s, description: %s, security: %s, upload_folder: %s",
            title,
            description,
            security,
            upload_folder,
        )
        if self.dummy_flag is False:
            time.sleep(self.TIMEOUT)
            asset_kwargs = {
                "title": title,
                "description": description,
                "parent": self.entity.folder(upload_folder),
            }
            if security:
                asset_kwargs["security_tag"] = security
            new_pa = self.entity.add_physical_asset(**asset_kwargs)
            if ident_dict is not None:
                self.ident_update(new_pa, ident_dict)
            if retention_policy is not None:
                self.retention_update(new_pa, retention_policy)
            if xml_data is not None:
                for ns, new_xml in xml_data.items():
                    self.xml_update(new_pa, ns, new_xml)
        else:
            new_pa = None
        return new_pa

    def so_upload(
        self,
        idx: Hashable,
        upload_folder: str,
        title: str,
        description: str | None = None,
        security: str | None = None,
        ident_dict: dict | None = None,
        xml_data: dict | None = None,
        retention_policy: str | None = None,
    ):
        try:
            if self.FILE_PATH in self.column_headers:
                logger.info(
                    "Creating new SO at index %s in folder %s with title %s",
                    idx,
                    upload_folder,
                    title,
                )
                logger.debug(
                    "SO creation parameters - idx: %s, upload_folder: %s, title: %s, description: %s, security: %s, ident_dict: %s, xml_data: %s, retention_policy: %s",
                    idx,
                    upload_folder,
                    title,
                    description,
                    security,
                    ident_dict,
                    xml_data,
                    retention_policy,
                )
                if self.dummy_flag is False:
                    time.sleep(self.TIMEOUT)
                    try:
                        folder_path = check_nan(self.df[self.FILE_PATH].loc[cast(Any, idx)])
                        if folder_path is None:
                            raise ValueError(f"Folder path for index {idx} is None")
                    except Exception as e:
                        logger.error(
                            "Failed to retrieve folder path for index %s", idx, exc_info=e
                        )
                        raise
                    if os.path.isfile(folder_path):
                        logger.warning("Folder marked as SO-Upload. Ignoring file...")
                        return None
                    elif os.path.isdir(folder_path):
                        try:
                            self.entity.folder(upload_folder)
                        except Exception as e:
                            logger.error(
                                "Failed to access folder %s on Preservica Server, possibly not a valid folder.",
                                upload_folder, exc_info=e
                            )
                            raise
                        file_list = [
                            p.path for p in os.scandir(folder_path) if os.path.isfile(p)
                        ]
                        sip = complex_asset_package(
                            preservation_files_list=file_list,
                            parent_folder=upload_folder,
                            **_asset_package_options(
                                title, description, security, ident_dict, xml_data
                            ),
                        )
                        if sip is None:
                            raise RuntimeError(
                                f"Failed to create complex asset package for folder {folder_path}"
                            )
                        with upload_progress(sip, self.show_progress) as callback:
                            upload_result = self.upload.upload_zip_package(
                                sip, folder=upload_folder, callback=callback
                            )
                        if self.retention_flag is True:
                            time.sleep(self.TIMEOUT)
                            self.retention_update(upload_result, retention_policy)
                        return upload_result
                    else:
                        logger.warning(
                            "Path marked as SO-Upload is not a valid file or folder path. Ignoring entry..."
                        )
                        return None
                else:
                    return None
            else:
                logger.error("The upload path column: %s is missing in the spreadsheet " \
                "Please ensure it is included in the spreadsheet", self.FILE_PATH)
                raise KeyError
        except Exception as e:
            logger.error("An error occurred while processing the upload path for index: %s", idx, exc_info=e)
            raise

    def so_crawl_alt(
        self,
        idx: Hashable,
        upload_folder: str,
        title: str,
        description: str | None = None,
        security: str | None = None,
        ident_dict: dict | None = None,
        xml_data: dict | None = None,
        retention_policy: str | None = None,
    ):
        if self.FILE_PATH in self.column_headers:
            folder_path = check_nan(self.df[self.FILE_PATH].loc[cast(Any, idx)])
            if folder_path is None:
                raise Exception(
                    f"The upload path for {idx} is set to blank, please ensure a valid path is given"
                )
            if os.path.isdir(folder_path):

                def upload_loop(self, path_list, parent_folder=None):
                    for p in path_list:
                        logger.info("Processing path: %s", p)
                        logger.debug(
                            "Parent folder: %s, Current path: %s", parent_folder, p
                        )
                        if self.dummy_flag is False:
                            time.sleep(self.TIMEOUT)
                            f_list = [
                                f.path for f in os.scandir(p) if os.path.isfile(f)
                            ]
                            d_list = [d.path for d in os.scandir(p) if os.path.isdir(d)]
                            sip = complex_asset_package(
                                f_list, parent_folder=parent_folder
                            )
                            if sip is None:
                                msg = (
                                    "Failed to create complex asset package for folder %s"
                                    % folder_path
                                )
                                raise RuntimeError(msg)
                            with upload_progress(sip, self.show_progress) as callback:
                                upload = self.upload.upload_zip_package(
                                    sip, folder=parent_folder, callback=callback
                                )
                            upload_loop(d_list, upload)

                logger.info("Processing folder path: %s", folder_path)
                logger.debug(
                    "Upload folder: %s, Folder path: %s", upload_folder, folder_path
                )
                if self.dummy_flag is False:
                    time.sleep(self.TIMEOUT)
                    upload_loop([folder_path], upload_folder)
            else:
                logger.warning("Folder marked as SO-Crawl. Ignoring file...")
        else:
            raise Exception(
                f"The upload path column: {self.FILE_PATH} is not present in the spreadsheet; "
                "please ensure it is with a valid path to folder"
            )

    def so_crawl(
        self,
        idx: Hashable,
        upload_folder: str,
        title: str,
        description: str | None = None,
        security: str | None = None,
        ident_dict: dict | None = None,
        xml_data: dict | None = None,
        retention_policy: str | None = None,
    ):
        time.sleep(self.TIMEOUT)
        if self.FILE_PATH in self.column_headers:
            folder_path = check_nan(self.df[self.FILE_PATH].loc[cast(Any, idx)])
            if folder_path is None:
                raise Exception(
                    f"The file path for {idx} is set to blank, please ensure a valid path is given"
                )
            if os.path.isdir(folder_path):
                logger.info(
                    "Uploading folder: %s to Preservica folder: %s",
                    folder_path,
                    upload_folder,
                )
                logger.debug(
                    "Folder path: %s, Upload folder: %s", folder_path, upload_folder
                )
                if self.dummy_flag is False:
                    self.upload.crawl_filesystem(
                        folder_path,
                        bucket_name=None,
                        preservica_parent=upload_folder,
                        callback=not self.show_progress,
                    )
                    return upload_folder
                else:
                    return None
            else:
                logger.warning("Folder marked as SO-Crawl. Ignoring file...")
                return None
        else:
            raise Exception(
                f"The upload path column: {self.FILE_PATH} is not present in the spreadsheet; "
                "please ensure it is with a valid path to folder"
            )

    def io_upload(
        self,
        idx: Hashable,
        upload_folder: str,
        title: str,
        description: str | None = None,
        security: str | None = None,
        ident_dict: dict | None = None,
        xml_data: dict | None = None,
        retention_policy: str | None = None,
    ):

        if self.FILE_PATH in self.column_headers:
            file_path = str(self.df[self.FILE_PATH].loc[cast(Any, idx)])
            if not check_nan(file_path):
                raise Exception(
                    f"The upload path for {idx} is set to blank, please ensure a valid path is given"
                )
            if os.path.isfile(file_path):
                if self.dummy_flag is False:
                    if not file_path.endswith(".zip"):
                        sip = simple_asset_package(
                            preservation_file=file_path,
                            parent_folder=upload_folder,
                            **_asset_package_options(
                                title, description, security, ident_dict, xml_data
                            ),
                        )
                    else:
                        sip = file_path
                    if sip is None:
                        msg = f"Failed to create simple asset package for file {file_path}"
                        raise RuntimeError(msg)
                    with upload_progress(sip, self.show_progress) as callback:
                        new_io = self.upload.upload_zip_package(
                            sip, folder=upload_folder, callback=callback
                        )
                    if self.retention_flag is True:
                        time.sleep(self.TIMEOUT)
                        self.retention_update(new_io, retention_policy)
                    return upload_folder
                else:
                    return None
            else:
                logger.warning("File marked as IO-Upload. Ignoring folder...")
                return None
        else:
            raise Exception(
                f"The upload path column: {self.FILE_PATH} is not present in the spreadsheet; "
                "please ensure it is with a valid path to folder"
            )

    def io_pax_upload(
        self,
        idx: Hashable,
        upload_folder: str,
        title: str,
        description: str | None = None,
        security: str | None = None,
        ident_dict: dict | None = None,
        xml_data: dict | None = None,
        retention_policy: str | None = None,
    ):

        if self.FILE_PATH in self.column_headers:
            file_path = str(self.df[self.FILE_PATH].loc[cast(Any, idx)])
            if not check_nan(file_path):
                raise Exception(
                    f"The upload path for {idx} is set to blank, please ensure a valid path is given"
                )
            if os.path.isfile(file_path):
                if self.dummy_flag is False:
                    if not file_path.endswith(".zip"):
                        sip = self.pax_create(
                            idx, title, description, security, ident_dict, xml_data
                        )
                    else:
                        sip = file_path
                    if sip is None:
                        msg = "Failed to create pax for file %s" % file_path
                        raise RuntimeError(msg)
                    with upload_progress(sip, self.show_progress) as callback:
                        new_io = self.upload.upload_zip_package(
                            sip, folder=upload_folder, callback=callback
                        )
                    if self.retention_flag is True:
                        time.sleep(self.TIMEOUT)
                        self.retention_update(new_io, retention_policy)
                    return upload_folder
                else:
                    return None
            else:
                logger.warning("File marked as IO-Upload. Ignoring folder...")
                return None
        else:
            raise Exception(
                f"The upload path column: {self.FILE_PATH} is not present in the spreadsheet; "
                "please ensure it is with a valid path to folder"
            )

    """
    # Needs a rework.
    def so_pax_upload(self, idx: int, upload_folder: str, title: str, description: Optional[str] = None, security: Optional[str] = None, ident_dict: Optional[dict] = None):
        
        if description is None:
            description = ""
        if security is None:
            security = ""
        if all({self.PATH_FIELD and self.PAX_PRES_FIELD and self.PAX_PRES_FIELD} in self.column_headers):
            pres_folder_path = check_nan(self.df[self.PRES_UPLOAD_FIELD].loc[idx].item())
            access_folder_path = check_nan(self.df[self.ACCESS_UPLOAD_FIELD].loc[idx].item())
            if pres_folder_path is None:
                print(f'Either Access or Upload path for {idx} is set to blank, please ensure a valid path is given for both')
                time.sleep(self.TIMEOUT)
                raise SystemExit()
            if all(os.path.isdir(pres_folder_path), os.path.isdir(access_folder_path)):
                acc_file_list = [pth.path for pth in os.scandir(access_folder_path)]
                pres_file_list = [pth.path for pth in os.scandir(pres_folder_path)]
                sip = complex_asset_package(pres_file_list,acc_file_list,parent_folder=upload_folder,
                                            Title=title,Description=description,SecurityTag=security,
                                            Asset_Metadata=xml_dict,Identifiers=ident_dict,)
                callback = UploadProgressCallback(sip)
                self.upload.upload_zip_package(sip, folder=upload_folder, callback=callback)
                return upload_folder
        else:
            print(f'The upload path columns: {self.PRES_UPLOAD_FIELD, self.ACCESS_UPLOAD_FIELD} are not present in the spreadsheet; please ensure they are with a valid path to folder')
            time.sleep(5)
            raise SystemExit()
    """

    def _process_rows(self, data_dict: dict) -> None:
        """
        Method to process rows from the data dictionary, handling entity references and document types.
        """
        try:
            keys = list(data_dict.keys())
            input_hash: str | None = None
            if self.disable_continue:
                start_pos, last_ref = 0, None
            else:
                input_hash = self._input_hash()
                start_pos, last_ref = self._load_checkpoint("upload", keys, input_hash)
            with row_progress(
                len(keys), start_pos, "Upload rows", self.show_progress
            ) as progress:
                for position in range(start_pos, len(keys)):
                    idx = cast(Any, keys[position])
                    reference_dict = data_dict.get(idx)
                    if reference_dict is not None:
                        upload_ref = check_nan(reference_dict.get(self.UPLOAD_REF))
                        upload_type = reference_dict.get(self.UPLOAD_TYPE)
                        if upload_ref is None or str(upload_ref).strip().lower() in {
                            "",
                            "use parent",
                        }:
                            if last_ref is None:
                                raise ValueError(
                                    f"No previously created SO is available for row {idx}. "
                                    "Provide an explicit upload reference or create an SO first."
                                )
                            upload_ref = last_ref
                        logger.info(
                            "Processing Row Index: %s, Uploading to: %s",
                            idx,
                            upload_ref,
                        )
                        if not self.disable_continue:
                            self._save_checkpoint(
                                "upload", position, True, input_hash, last_ref
                            )
                        result = self._process_upload_row(
                            idx, str(upload_ref), str(upload_type)
                        )
                        if upload_type == "SO-Create":
                            if result is None and self.dummy_flag:
                                last_ref = None
                            else:
                                created_ref = getattr(result, "reference", None)
                                if (
                                    not isinstance(created_ref, str)
                                    or not created_ref.strip()
                                ):
                                    raise ValueError(
                                        f"SO creation for row {idx} returned no folder reference"
                                    )
                                last_ref = created_ref
                        if not self.disable_continue:
                            self._save_checkpoint(
                                "upload", position + 1, False, input_hash, last_ref
                            )
                        progress.update(1)
                    else:
                        raise ValueError(f"No data found for index: {idx}")
        except KeyboardInterrupt:
            logger.warning(
                "Upload interrupted. Check Preservica before resuming an in-progress row."
            )
            raise
        except Exception as e:
            logger.error(
                "An unexpected error occurred during the upload process.", exc_info=e
            )
            raise

    def _process_verify_upload_ref(self, upload_folder: str):
        """
        Method to verify the entity as a valid folder to upload to.
        """
        try:
            parent_ent = self.entity.folder(upload_folder).reference
            logger.info(
                "Verified entity: %s for upload folder: %s", parent_ent, upload_folder
            )
            return parent_ent
        except Exception as e:
            logger.warning(
                "Failed to verify entity: %s as folder. Skipping Entry",
                upload_folder,
                exc_info=e,
            )
            return None

    def _process_upload_row(self, idx: Hashable, upload_folder: str, upload_type: str):
        """
        Main processing function for upload mode.
        """
        time.sleep(self.TIMEOUT)

        try:
            if self.verify_upload_ref is True or self.use_parent_of_asset is True:
                logger.info("Verifying upload folder: %s", upload_folder)
                verified_folder = self._process_verify_upload_ref(upload_folder)
                if verified_folder is None and self.use_parent_of_asset is True:
                    verified_folder = self.entity.asset(upload_folder).parent
                if not isinstance(verified_folder, str) or not verified_folder:
                    raise RuntimeError(f"No valid upload folder: {upload_folder}")
                upload_folder = verified_folder
            if (
                self.use_parent_of_asset is True
                and self._process_verify_upload_ref(upload_folder) is None
            ):
                upload_folder = self.entity.asset(upload_folder).parent
                logger.info(
                    "Entity: %s, is an Asset. As use_parent_of_asset is True, using its parent entity.",
                    upload_folder,
                )
            title, description, security = self.xip_lookup(idx)
            if title is None:
                title = self.df[self.FILE_PATH].loc[cast(Any, idx)].split(os.sep)[-1]
            ident_dict = self.ident_lookup(idx, self.IDENTIFIER_DEFAULT)
            retention_policy = self.retention_lookup(idx)
            xml_dict = {}
            if self.metadata_flag is not None:
                xmls = self.generate_descriptive_metadata(idx, self.xml_files)
                if xmls is not None:
                    for x in xmls:
                        ns = list(x.keys())[0]
                        assert isinstance(ns, str)
                        new_xml = x.get(ns)
                        assert isinstance(new_xml, etree._ElementTree)
                        xml_dict.update({ns: new_xml})

            if upload_type == "PAX-Create":
                new_pax = self.pax_create(
                    idx, title, description, security, ident_dict, xml_dict
                )
                return new_pax

            elif upload_type == "SO-Create":
                return self.so_create(
                    upload_folder,
                    title,
                    description,
                    security,
                    ident_dict,
                    xml_dict,
                    retention_policy,
                )

            elif upload_type == "PA-Create":
                return self.pa_create(
                    upload_folder,
                    title,
                    description,
                    security,
                    ident_dict,
                    xml_dict,
                    retention_policy,
                )

            # elif upload_type == "SO-PAX-Upload":
            #    new_pax = self.so_pax_upload(idx,upload_folder,title,description,security,ident_dict)
            #    return new_pax

            elif upload_type == "SO-Upload":
                return self.so_upload(
                    idx,
                    upload_folder,
                    title,
                    description,
                    security,
                    ident_dict,
                    xml_dict,
                    retention_policy,
                )

            elif upload_type == "SO-Crawl":
                return self.so_crawl(
                    idx, upload_folder, title, description, security, ident_dict
                )

            elif upload_type == "SO-Crawl-Alt":
                return self.so_crawl_alt(
                    idx, upload_folder, title, description, security, ident_dict
                )

            elif upload_type == "IO-PAX-Upload":
                return self.io_pax_upload(
                    idx,
                    upload_folder,
                    title,
                    description,
                    security,
                    ident_dict,
                    xml_dict,
                    retention_policy,
                )

            elif upload_type == "IO-Upload":
                return self.io_upload(
                    idx,
                    upload_folder,
                    title,
                    description,
                    security,
                    ident_dict,
                    xml_dict,
                    retention_policy,
                )
            else:
                logger.warning(
                    "Upload mode for %s is not currently supported, skipping...",
                    upload_type,
                )
                return None
        except RuntimeError as e:
            logger.error("Upload mode processing failed for index %s with document type %s", idx, upload_type, exc_info=e)
            raise
        except Exception as e:
            logger.error("Unexpected error during upload mode processing for index %s with document type %s", idx, upload_type, exc_info=e)
            raise

    def main(self):
        """
        Main loop for processing the spreadsheet and applying updates to Preservica entities.

        This method initializes the dataframe, sets input flags, logs into Preservica,
        and processes rows based on the configured flags for metadata, retention, and upload.
        It also handles exceptions and logs the progress.
        """
        try:
            self.init_df()
            self._set_input_flags()
            self.login_preservica()
            if self.metadata_flag is not None:
                self.xml_files = self.init_generate_descriptive_metadata()
            if self.retention_flag is True:
                self.get_retentions()
            try:
                if (self.UPLOAD_REF and self.UPLOAD_TYPE) in self.column_headers:
                    logger.debug(
                        "%s and %s columns found, proceeding with upload.",
                        self.UPLOAD_REF,
                        self.UPLOAD_TYPE,
                    )
                    data_dict = self.df[[self.UPLOAD_REF, self.UPLOAD_TYPE]].to_dict(
                        orient="index"
                    )
                else:
                    logger.warning(
                        "Ensure %s and %s columns are present in the spreadsheet.",
                        self.UPLOAD_REF,
                        self.UPLOAD_TYPE,
                    )
                    raise ValueError(
                        "Upload mode enabled but no Upload Reference or Upload Type column found. Please ensure you have a column with either Upload Reference or Upload Type as the header to use upload mode."
                    )
            except KeyError as e:
                message = f'Key Error: {e} Please ensure that the "Upload Reference" and "Upload Type" columns are in your spreadsheet when using upload mode.'
                raise KeyError(message) from e
            except Exception as e:
                logger.error(
                    "An unexpected error occurred during upload column processing.",
                    exc_info=e,
                )
                raise
            self._process_rows(data_dict)
            if not self.disable_continue:
                self._remove_checkpoint("upload")

            logger.info("Process completed.")
        except Exception as e:
            logger.error(
                "An unexpected error occurred during the main upload process.",
                exc_info=e,
            )
            raise
