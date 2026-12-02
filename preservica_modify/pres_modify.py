"""
Preservica Mass Modify Tool

This tool is utilised to modify existing data on Preservica through the use of spreadsheets.
Allows for modification of XIP and XML data.

Author: Christopher Prince
license: Apache License 2.0"
"""

import configparser
import logging
import os

from lxml import etree
from pyPreservica import Entity, EntityType
from pyPreservica.common import ReferenceNotFoundException

from preservica_modify.auth import PreservicaAuth
from preservica_modify.common import check_nan
from preservica_modify.continuetokens import ContinueTokenHandler
from preservica_modify.data_retrieve import DataRetrieve
from preservica_modify.dataframes import DataFrameHandler
from preservica_modify.desc_metadata import DescriptiveMetadataHandler
from preservica_modify.lookups import LookupMixin
from preservica_modify.progress import row_progress
from preservica_modify.updates import UpdatesMixin

logger = logging.getLogger(__name__)

class PreservicaMassMod(PreservicaAuth,
                        LookupMixin,
                        UpdatesMixin,
                        DescriptiveMetadataHandler,
                        ContinueTokenHandler,
                        DataFrameHandler,
                        DataRetrieve):
    """
    Mass Modification Class
    """
    def __init__(self,
                 input_file: str,
                 metadata_dir: str = os.path.join(os.path.dirname(__file__), "metadata"),
                 blank_override: bool = False,
                 metadata: str | None = None,
                 delete_metadata_flag: bool = False,
                 descendants: set | None = None,
                 dummy: bool = False,
                 username: str | None = None,
                 password: str | None = None,
                 manager_username: str | None = None,
                 manager_password: str | None = None,
                 server: str | None = None,
                 tenant: str | None = None,
                 credentials: str = os.path.join(os.getcwd(),"credentials.properties"),
                 delete: bool = False,
                 use_keyring: bool = False,
                 keyring_service: str = "preservica_modify",
                 save_password_to_keyring: bool = False,
                 disable_continue: bool = False,
                 column_sensitivity: bool = False,
                 options_file: str = os.path.join(os.path.dirname(__file__),'options', 'options.properties'),
                 use_remote_xmls: bool = False,
                 checkpoint_hash: bool = True,
                 disable_default_override: bool = False,
                 date_headers: list[str] | None = None,
                 show_progress: bool = False):
        
        self.metadata_dir = metadata_dir
        self.metadata_flag = metadata
        self.delete_metadata_flag = delete_metadata_flag
        self.dummy_flag = dummy
        self.blank_override = blank_override
        self.delete_flag = delete
        self.descendants_flag = descendants
        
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
        self.use_remote_xmls = use_remote_xmls
        self.disable_default_override = disable_default_override
        self.date_headers = date_headers if date_headers is not None else []

        if options_file is None:
            options_file = os.path.join(os.path.dirname(__file__),'options','options.properties')
        self.parse_config(options_file=os.path.abspath(options_file), column_sensitivity=self.column_sensitivity)

        self.xnames: list[str] = []

    def parse_config(self, options_file: str, column_sensitivity: bool = False) -> None:
        config = configparser.ConfigParser()
        read_config = config.read(options_file, encoding='utf-8')
        if not read_config:
            logger.warning("Options file not found or not readable: %s. Using defaults.", options_file)

        section = config['options'] if 'options' in config else {}

        def column_check(key: str, default: str) -> str:
           return section.get(key, default).lower() if column_sensitivity else section.get(key, default)

        self.ENTITY_REF=column_check('ENTITY_REF', 'Entity Ref')
        self.DOCUMENT_TYPE=column_check('DOCUMENT_TYPE', 'Document type')
        self.TITLE_FIELD=column_check('TITLE_FIELD', 'Title')
        self.DESCRIPTION_FIELD=column_check('DESCRIPTION_FIELD', 'Description')
        self.SECURITY_FIELD=column_check('SECURITY_FIELD', 'Security')
        self.RETENTION_FIELD=column_check('RETENTION_FIELD', 'Retention Policy')
        self.MOVETO_FIELD=column_check('MOVETO_FIELD', 'Move to')
        self.DELETE_FIELD=column_check('DELETE_FIELD', 'Delete')
        self.IDENTIFIER_FIELD=column_check('IDENTIFIER_FIELD', 'Identifier')
        self.FILE_PATH=column_check('FILE_PATH', 'FullName')       
        self.ARCREF_FIELD=column_check('ARCREF_FIELD', 'Archive_Reference')
        self.ACCREF_FIELD=column_check('ACCREF_FIELD', 'Accession_Reference')
        self.DELETE_METADATA_FIELD=column_check('DELETE_METADATA_FIELD', 'Delete Metadata')
        self.DELETE_ALL_METADATA_FIELD=column_check('DELETE_ALL_METADATA_FIELD', 'Delete All Metadata')

        # Do not lowercase
        self.IDENTIFIER_DEFAULT=section.get('IDENTIFIER_DEFAULT', 'code')
        self.ARCREF_CODE=section.get('ARCREF_CODE', 'code')
        self.ACCREF_CODE=section.get('ACCREF_CODE', 'accref')

        logger.debug('Configuration loaded: %s', section)

    def _process_descent(self,idx: int, descendant_ent: Entity, entity_type: EntityType, title: str | None = None, description: str | None = None, security: str | None = None):
        """
        Process function for descendants, separated to avoid repetition.
        """
        if self.descendants_flag is None:
            raise ValueError('Descendants flag not set, cannot process descendants. Ensure you have selected at least 1 option for descendants processing.')
        if not any(x in ["include-xml","include-retention","include-description","include-security","include-title","include-identifiers"] for x in self.descendants_flag):
            raise ValueError('No data to process. Ensure you select 1 option of data to edit')
        if any(x in ["include-xml","include-all"] for x in self.descendants_flag) and self.metadata_flag is not None:
            xmls = self.generate_descriptive_metadata(idx, self.xml_files)
            if xmls is not None:                                
                for x in xmls:
                    rawxnames = x.get('xnames')
                    if isinstance(rawxnames, list):
                        self.xnames = [x for x in rawxnames if isinstance(x, str)]
                    ns = next(iter(x.keys()))
                    xml_new = x.get(ns)
                    if isinstance(xml_new, etree._ElementTree):
                        self.xml_update(descendant_ent, ns, xml_new)
        if any(x in ["include-identifiers","include-all"] for x in self.descendants_flag):
            self.ident_update(descendant_ent, self.ident_lookup(idx, self.IDENTIFIER_DEFAULT))
        xip_fields: dict[str, str | None] = {}
        if any(x in ["include-all","include-title","include-description","include-security"] for x in self.descendants_flag):
            if "include-title" in self.descendants_flag:
                logger.debug('Processing title for descendant at index: %s', idx)
                xip_fields["title"] = title
            if any(x in ["include-all","include-description"] for x in self.descendants_flag):
                xip_fields["description"] = description
            if any(x in ["include-all","include-security"] for x in self.descendants_flag) and self.SECURITY_FIELD in self.column_headers:
                xip_fields["security"] = security
            self.xip_update(descendant_ent,**xip_fields)
        if entity_type == EntityType.ASSET and self.retention_flag is True and any(x in ["include-retention","include-all"] for x in self.descendants_flag):
            self.retention_update(descendant_ent, self.retention_lookup(idx))

    def _process_descendants(self, idx: int, ent: Entity, title: str | None = None, description: str | None = None, security: str | None=None):            
        """
        Descendants handling.
        """
        if self.descendants_flag and ent.entity_type == EntityType.FOLDER:
            for ent_dir in self.entity.all_descendants(ent):
                if ent_dir.entity_type is None:
                    logger.info('No descendants found for entity: %s', ent.reference)
                    continue
                logger.info('Processing Descendant: %s', ent_dir.reference)
                descendant_ent = self.entity.entity(ent_dir.entity_type, ent_dir.reference)
                if "include-assets" in self.descendants_flag and descendant_ent.entity_type == EntityType.ASSET:
                    self._process_descent(idx, descendant_ent, EntityType.ASSET, title=title, description=description, security=security)
                elif "include-folders" in self.descendants_flag and descendant_ent.entity_type == EntityType.FOLDER:
                    self._process_descent(idx, descendant_ent, EntityType.FOLDER, title=title, description=description, security=security)

    def _process_rows(self, data_dict: dict) -> None:
        """
        Method to process rows from the data dictionary, handling entity references and document types.
        """
        idx = None
        try:
            keys = list(data_dict.keys())
            input_hash: str|None = None
            if self.disable_continue:
                start_pos = 0
            else:
                input_hash = self._input_hash()
                start_pos, _ = self._load_checkpoint("modify", keys, input_hash)
            with row_progress(len(keys), start_pos, "Modify rows", self.show_progress) as progress:
                for position in range(start_pos, len(keys)):
                    idx = keys[position]
                    reference_dict = data_dict.get(idx)
                    if reference_dict is not None:
                        ref = check_nan(reference_dict.get(self.ENTITY_REF))
                        if ref is None:
                            logger.warning('No reference found for index: %s, skipping to next row.', idx)
                            if not self.disable_continue:
                                self._save_checkpoint("modify", position + 1, False, input_hash)
                            progress.update(1)
                            continue
                        doc_type = check_nan(reference_dict.get(self.DOCUMENT_TYPE))
                        if doc_type is None:
                            logger.warning('No document type found for index: %s, attempting to retrieve entity without document type.', idx)
                    else:
                        raise ValueError(f'No data found for index: {idx}')
                    logger.info('Processing Row Index: %s, Reference: %s', idx, ref)
                    if not self.disable_continue:
                        self._save_checkpoint("modify", position, True, input_hash)
                    ent = self._process_fetch_ent(ref, doc_type)
                    if ent is not None:
                        self._process_row_ent(ent, idx)
                    else:
                        logger.warning('Entity not found for reference %s, skipping to next row.', ref)
                    if not self.disable_continue:
                        self._save_checkpoint("modify", position + 1, False, input_hash)
                    progress.update(1)
        except KeyboardInterrupt:
            logger.warning('Modification interrupted. Check Preservica before resuming an in-progress row.')
            raise
        except Exception as e:
            logger.error("An unexpected error occurred during row modification for index: %s", idx, exc_info=e)
            raise

     
    # Setup for Local Definition of Entity?
    def _process_fetch_ent(self, ref: str, doc_type: str | None = None) -> Entity | None:
        """
        Fetches the entity based on the reference and document type.

        Args:
            ref (str): The reference identifier for the entity.
            doc_type (Optional[str]): The document type, either "SO" for folder or "IO" for asset.

        Returns:
            Optional[Entity]: The retrieved entity if found, otherwise None.
        """
        if doc_type not in {None, "SO", "IO"}:
            raise ValueError(f'Unsupported document type for reference {ref}: {doc_type}')

        try:
            if doc_type is not None:
                if doc_type == "SO":
                    ent = self.entity.folder(ref)
                else:
                    ent = self.entity.asset(ref)
                return ent
            else:
                #This is a lazy lookup solution to the issue of not being able to determine if the entity is a folder or asset.
                try:
                    ent = self.entity.asset(ref)
                except ReferenceNotFoundException as exc:
                    logger.info(
                        'Reference %s was not found as an asset; trying it as a folder: %s',
                        ref,
                        exc,
                    )
                    try:
                        ent = self.entity.folder(ref)
                    except ReferenceNotFoundException as exc:
                        logger.debug(
                            'Reference %s was not found as a folder either: %s',
                            ref,
                            exc,
                        )
                        ent = None
                return ent
        except Exception as e:
            logger.warning('Error retrieving entity with reference %s: %s, skipping to next row.', ref, e)
            raise 

    # Use retention_dict instead of lookups?
    def _process_row_ent(self, ent: Entity, idx: int) -> None:
        """
        Process the entity for the given row index, applying updates based on the configured flags and lookup values.
        """
        if self.delete_flag is True:
            delete_check = self.delete_update(idx, ent)
            if delete_check is True:
                return
        title = description = security = None
        if any([self.title_flag, self.description_flag, self.security_flag]) is True:
            title, description, security = self.xip_lookup(idx)
            self.xip_update(ent,title,description,security)
        self.ident_update(ent, self.ident_lookup(idx, self.IDENTIFIER_DEFAULT))

        if self.delete_metadata_flag is True:
            schema_list = self.init_schema_list()
            if self.delete_individual_metadata_flag is True:
                delete_meta_check = self.delete_metadata_lookup(idx)
                if delete_meta_check is True:
                    for schema in schema_list:
                        self.delete_metadata_update(ent, schema)
            elif self.delete_all_metadata_flag is True:
                delete_all_meta_check = self.delete_all_metadata_lookup(idx)
                if delete_all_meta_check is True:
                    self.delete_all_metadata_update(ent)
            else:
                logger.info("No delete metadata flags are set for this row.")

        if self.metadata_flag is not None:
            xmls = self.generate_descriptive_metadata(idx, self.xml_files)
            if xmls is not None:                                
                for x in xmls:
                    rawxnames = x.get('xnames')
                    if isinstance(rawxnames, list):
                        self.xnames = [x for x in rawxnames if isinstance(x, str)]
                    ns = next(iter(x.keys()))
                    if not isinstance(ns, str):
                        logger.warning('Invalid namespace retrieved for index %s, expected string but got %s. Skipping XML update for this file.', idx, type(ns))
                        continue
                    xml_new = x.get(ns)
                    if not isinstance(xml_new, etree._ElementTree):
                        logger.warning('Invalid XML data retrieved for index %s, expected etree._ElementTree but got %s. Skipping XML update for this file.', idx, type(xml_new))
                        continue
                    self.xml_update(ent, ns, xml_new)
        if ent.entity_type == EntityType.ASSET and self.retention_flag is True:
            self.retention_update(ent, self.retention_lookup(idx))
        self.move_update(idx, ent)
        self._process_descendants(idx, ent, title=title, description=description, security=security)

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
                self.xml_files = self.init_generate_descriptive_metadata(remote_xmls=self.use_remote_xmls)
            if self.retention_flag is True:
                self.get_retentions()
            if self.DOCUMENT_TYPE in self.column_headers:
                data_dict = self.df[[self.ENTITY_REF, self.DOCUMENT_TYPE]].to_dict(orient='index')
            else:
                data_dict = self.df[[self.ENTITY_REF]].to_dict(orient='index')
            self._process_rows(data_dict)
            if not self.disable_continue:
                self._remove_checkpoint("modify")
            logger.info('Process completed.')
        except Exception as e:
            logger.error("An unexpected error occurred during the main process.", exc_info=e)
            raise