import logging
from collections.abc import Hashable

import pandas as pd

from preservica_modify.common import _cell, check_bool, check_nan

logger = logging.getLogger(__name__)


class LookupMixin:
    title_flag: bool
    description_flag: bool
    security_flag: bool
    blank_override: bool
    column_headers: list[str]
    original_column_headers: list[str]
    column_sensitivity: bool
    retention_flag: bool
    df: pd.DataFrame
    TITLE_FIELD: str
    DESCRIPTION_FIELD: str
    SECURITY_FIELD: str
    IDENTIFIER_FIELD: str
    ARCREF_FIELD: str
    ARCREF_CODE: str
    ACCREF_FIELD: str
    ACCREF_CODE: str
    IDENTIFIER_DEFAULT: str
    UPLOAD_REF: str
    UPLOAD_TYPE: str
    UPLOAD_TYPE_FIELD: str
    PAX_PRES_FIELD: str
    PAX_ACCESS_FIELD: str
    PAX_PATH: str
    MOVETO_FIELD: str
    DELETE_METADATA_FIELD: str
    DELETE_ALL_METADATA_FIELD: str
    FILE_PATH: str
    DELETE_FIELD: str
    RETENTION_FIELD: str

    def xip_lookup(self, idx: Hashable) -> tuple[str | None, str | None, str | None]:
        """
        Uses the pandas index to retrieve data from the "Title, Description and Security" columns. Sets data in Entity.
        :param idx: Pandas Index to lookup
        :param df: Pandas DataFrame containing the data
        :return: Tuple containing the title, description, and security values, or None if not found
        """

        if getattr(self, "df", None) is None:
            raise RuntimeError("Dataframe not initialised, cannot perform lookup")
        try:
            if self.title_flag:
                title = check_nan(_cell(self.df, idx, self.TITLE_FIELD))
                logger.debug("XIP Lookup Title: %s", title)
            else:
                title = None
            if self.description_flag:
                description = check_nan(_cell(self.df, idx, self.DESCRIPTION_FIELD))
                if description is None and self.blank_override is True:
                    description = None
                logger.debug("XIP Lookup Description: %s", description)
            else:
                description = None
            if self.security_flag:
                security = check_nan(_cell(self.df, idx, self.SECURITY_FIELD))
                logger.debug("XIP Lookup Security: %s", security)
            else:
                security = None
            return title, description, security
        except KeyError as e:
            logger.error("Key Error XIP Lookup, missing Column: %s please ensure column header's are an exact match...", idx, exc_info=e)
            raise
        except IndexError as e:
            logger.warning(
                "Index Error for XIP Lookup: %s it is likely you have removed or added a file/folder to the directory"
                "after generating the spreadsheet. An opex will still be generated but with missing title, description, or security values." \
                "To ensure values are present, ensure FullName column in the spreadsheet matches the directory structure.",
                idx,
                exc_info=e
            )
            return None, None, None
        except Exception as e:
            logger.error("An unexpected error occurred during XIP Lookup for index %s", idx, exc_info=e)
            raise

    def ident_lookup(
        self, idx: Hashable, default_key: str | None = None
    ) -> dict[str, str | None] | None:
        """
        Uses the pandas index to retrieve data from the "Identifier","Archive_Reference", columns. Sets identifiers in Entity.
        "Archive_Reference" & "Accession_Reference" are hard-set.

        :param idx: Pandas Index to lookup
        :param e: Entity to act upon
        :param key_default: Set the default key value
        """
        try:
            ident_dict = {}
            for header in zip(self.column_headers, self.original_column_headers):
                lookup_header = str(header[0])
                header = str(header[1])
                if any(
                    s in lookup_header
                    for s in {
                        self.IDENTIFIER_FIELD,
                        self.ARCREF_FIELD,
                        self.ACCREF_FIELD,
                    }
                ):
                    if f"{self.IDENTIFIER_FIELD}:" in lookup_header:
                        key_name = str(header).rsplit(":", 1)[-1]
                    else:
                        if self.ARCREF_FIELD in lookup_header:
                            key_name = self.ARCREF_CODE
                        elif self.ACCREF_FIELD in lookup_header:
                            key_name = self.ACCREF_CODE
                        elif self.IDENTIFIER_FIELD in header:
                            key_name = (
                                default_key if default_key else self.IDENTIFIER_DEFAULT
                            )
                        else:
                            key_name = (
                                default_key if default_key else self.IDENTIFIER_DEFAULT
                            )
                    ident = check_nan(_cell(self.df, idx, lookup_header))
                    logger.debug("Identifier Lookup for %s: %s", key_name, ident)
                    ident_dict.update({key_name: ident})
            if len(ident_dict) == 0:
                ident_dict = None
            return ident_dict
        except KeyError as e:
            logger.error("Key Error for Identifier Lookup, missing Column: %s please ensure column header's are an exact match...", idx, exc_info=e)
            raise
        except IndexError as e:
            logger.warning(
                "Index Error for Identifier Lookup: %s it is likely you have removed or added a file/folder to the directory"
                "after generating the spreadsheet. An opex will still be generated but with no identifiers." \
                "To ensure values are present, ensure FullName column in the spreadsheet matches the directory structure.",
                idx, exc_info=e
            )
        except Exception as e:
            logger.error("An unexpected error occurred during Identifier Lookup for index %s", idx, exc_info=e)
            raise

    def retention_lookup(self, idx: Hashable):
        """
        Uses the pandas index to retrieve data from the "Retention Policy" column

        Matched against the policies obtained in the obtain_retentions function.

        :param idx: Pandas Index to lookup
        :param e: Entity to act upon
        """
        try:
            if self.retention_flag:
                retention_policy = check_nan(_cell(self.df, idx, self.RETENTION_FIELD))
            else:
                retention_policy = None
            logger.debug("Retention Lookup for %s: %s", idx, retention_policy)
            return retention_policy
        except KeyError as e:
            logger.error("Key Error Retention Lookup, missing Column: %s please ensure column header's are an exact match...", idx, exc_info=e)
            raise
        except IndexError as e:
            logger.warning(
                "Index Error for Retention Lookup: %s it is likely you have removed or added a file/folder to the directory"
                "after generating the spreadsheet. An opex will still be generated but with no identifiers."
                "To ensure values are present, ensure FullName column in the spreadsheet matches the directory structure.",
                idx, exc_info=e
            )
        except Exception as e:
            logger.error("An unexpected error occurred during Retention Lookup for index %s", idx, exc_info=e)
            raise

    def pax_lookup(
        self, idx: Hashable
    ) -> tuple[str | None, list | None, list | None] | None:
        try:
            pax_path = check_nan(_cell(self.df, idx, self.PAX_PATH))
            if not pax_path:
                logger.warning("PAX path is not set for index %s", idx)
                return None, None, None
            pax_dict = self.df.loc[
                self.df[self.PAX_PATH] == pax_path,
                [self.FILE_PATH, self.PAX_PRES_FIELD, self.PAX_ACCESS_FIELD]
            ].to_dict(orient="index")
            for row in pax_dict.values():
                file_access = check_bool(row.get(self.PAX_ACCESS_FIELD))
                file_preservation = check_bool(row.get(self.PAX_PRES_FIELD))
                if not file_access and not file_preservation:
                    logger.info(
                        "Preservation/Access is not set for %s, setting Preservation to True by default",
                        (idx, pax_path)
                    )
                    row[self.PAX_PRES_FIELD] = True

                elif file_access and file_preservation:
                    logger.info(
                        "Both Preservation and Access are set to True for PAX: %s, only using Preservation file in PAX",
                        (idx, pax_path)
                    )
                    row[self.PAX_ACCESS_FIELD] = False
                
            pres_list = [
                v.get(self.FILE_PATH)
                for v in pax_dict.values()
                if check_bool(v.get(self.PAX_PRES_FIELD))
            ]
            
            logger.debug("PAX Preservation List for %s: %s", idx, pres_list)
            
            access_list = [
                v.get(self.FILE_PATH)
                for v in pax_dict.values()
                if check_bool(v.get(self.PAX_ACCESS_FIELD))
            ]
            
            logger.debug("PAX Access List for %s: %s", idx, access_list)

            if len(pres_list) == 0 and len(access_list) > 0:
                logger.info(
                    "No Preservation files found for PAX: %s, but Access files are present. Using Access files as Preservation list",
                    (idx, pax_path)
                )
                pres_list = access_list.copy()
                access_list = None

            return pax_path, pres_list, access_list
        
        except KeyError as e:
            logger.error("Key Error for PAX Lookup, missing Column: %s please ensure column header's are an exact match...", idx, exc_info=e)
            raise
        except IndexError as e:
            logger.warning(
                "Index Error for PAX Lookup: %s it is likely you have removed or added a file/folder to the directory"
                "after generating the spreadsheet. An opex will still be generated but with no identifiers." \
                "To ensure values are present, please ensure FullName column in the spreadsheet matches the directory structure.",
                idx, exc_info=e
            )
        except Exception as e:
            logger.error("An unexpected error occurred during Pax Lookup for index: %s", idx, exc_info=e)
            raise

    def move_lookup(self, idx: Hashable):
        """
        Uses the pandas index to retrieve data from the "Move To" column.
        """
        try:
            return check_nan(_cell(self.df, idx, self.MOVETO_FIELD))
        except KeyError as e:
            logger.error("Key Error for PAX Lookup, missing Column: %s please ensure column header's are an exact match...", idx, exc_info=e)
            raise
        except IndexError as e:
            logger.warning(
                "Index Error for PAX Lookup: %s it is likely you have removed or added a file/folder to the directory"
                "after generating the spreadsheet. An opex will still be generated but with no identifiers." \
                "To ensure values are present, please ensure FullName column in the spreadsheet matches the directory structure.",
                idx, exc_info=e
            )
        except Exception as e:
            logger.error("An unexpected error occurred during Move Lookup for index: %s", idx, exc_info=e)
            raise

    def delete_lookup(self, idx: Hashable):
        """
        Uses the pandas index to retrieve data from the "Delete" column. If True initiates a Delete.                            self.xml_update(ent, ns, xml_new)
        Requires use of a .credentials file.

        Delete Flag must also be set.
        """
        try:
            return check_bool(_cell(self.df, idx, self.DELETE_FIELD))
        except KeyError as e:
            logger.error("Key Error for Delete Lookup, missing Column: %s please ensure column header's are an exact match...", idx, exc_info=e)
            raise
        except IndexError as e:
            logger.warning(
                "Index Error for Delete Lookup: %s it is likely you have removed or added a file/folder to the directory"
                "after generating the spreadsheet. An opex will still be generated but with no identifiers." \
                "To ensure values are present, please ensure FullName column in the spreadsheet matches the directory structure.",
                idx, exc_info=e
                )        
        except Exception as e:
            logger.error("An unexpected error occurred during Delete Lookup for index: %s", idx, exc_info=e)
            raise

    def delete_metadata_lookup(self, idx: Hashable):
        """
        Uses the pandas index to retrieve data from the "Delete Metadata" column. If True initiates a Delete All Metadata action.

        Delete Metadata Flag must also be set.
        """
        try:
            return check_bool(_cell(self.df, idx, self.DELETE_METADATA_FIELD))
        except KeyError as e:
            logger.error("Key Error for PAX Lookup, missing Column: %s please ensure column header's are an exact match...", idx, exc_info=e)
            raise
        except IndexError as e:
            logger.warning(
                "Index Error for PAX Lookup: %s it is likely you have removed or added a file/folder to the directory"
                "after generating the spreadsheet. An opex will still be generated but with no identifiers." \
                "To ensure values are present, please ensure FullName column in the spreadsheet matches the directory structure.",
                idx, exc_info=e
            )
        except Exception as e:
            logger.error("An unexpected error occurred during Delete Metadata Lookup for index: %s", idx, exc_info=e)
            raise

    def delete_all_metadata_lookup(self, idx: Hashable):
        """
        Uses the pandas index to retrieve data from the "Delete All Metadata" column. If True initiates a Delete All Metadata action.

        Delete All Metadata Flag must also be set.
        """
        try:
            return check_bool(_cell(self.df, idx, self.DELETE_ALL_METADATA_FIELD))
        except KeyError as e:
            logger.error("Key Error for PAX Lookup, missing Column: %s please ensure column header's are an exact match...", idx, exc_info=e)
            raise
        except IndexError as e:
            logger.warning(
                "Index Error for PAX Lookup: %s it is likely you have removed or added a file/folder to the directory"
                "after generating the spreadsheet. An opex will still be generated but with no identifiers." \
                "To ensure values are present, please ensure FullName column in the spreadsheet matches the directory structure.",
                idx, exc_info=e
            )
        except Exception as e:
            logger.error("An unexpected error occurred during Delete All Metadata Lookup for index: %s", idx, exc_info=e)
            raise
