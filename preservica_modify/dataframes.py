import logging
import os

import pandas as pd

from preservica_modify.common import fmthelper

logger = logging.getLogger(__name__)

class DataFrameHandler:

    df: pd.DataFrame
    TITLE_FIELD: str
    DESCRIPTION_FIELD: str
    SECURITY_FIELD: str
    RETENTION_FIELD: str
    MOVETO_FIELD: str
    DELETE_METADATA_FIELD: str
    DELETE_ALL_METADATA_FIELD: str
    column_headers: list[str]
    original_column_headers: list[str]
    date_headers: list[str]|None
    title_flag: bool
    description_flag: bool
    security_flag: bool
    retention_flag: bool
    dest_flag: bool
    move_flag: bool
    delete_individual_metadata_flag: bool
    delete_all_metadata_flag: bool

    def __init__(self, input_file: str, column_sensitivity: bool = False):
        self.input_file = input_file
        self.column_sensitivity = column_sensitivity

    def _set_input_flags(self) -> None:
        """
        Sets the input flags
        """
        self.title_flag = False
        self.description_flag = False
        self.security_flag = False
        self.retention_flag = False
        self.dest_flag = False
        self.move_flag = False
        self.delete_individual_metadata_flag = False
        self.delete_all_metadata_flag = False
        if self.TITLE_FIELD in self.column_headers:
            self.title_flag = True
        if self.DESCRIPTION_FIELD in self.column_headers:
            self.description_flag = True
        if self.SECURITY_FIELD in self.column_headers:
            self.security_flag = True
        if self.RETENTION_FIELD in self.column_headers:
            self.retention_flag = True
        if self.MOVETO_FIELD in self.column_headers:
            self.move_flag = True
        if self.DELETE_METADATA_FIELD in self.column_headers \
        and self.DELETE_ALL_METADATA_FIELD in self.column_headers:
            raise KeyError("Both 'Delete Metadata' and 'Delete All Metadata' fields are present. Only one should be used.")
        if self.DELETE_METADATA_FIELD in self.column_headers:
            self.delete_individual_metadata_flag = True
        if self.DELETE_ALL_METADATA_FIELD in self.column_headers:
            self.delete_all_metadata_flag = True

        logger.debug(
            'Input Flags - Title: %s, Description: %s, Security: %s, Retention: %s, Move: %s',
            self.title_flag,
            self.description_flag,
            self.security_flag,
            self.retention_flag,
            self.move_flag,
        )

    def init_df(self) -> None:

        input_fmt = fmthelper(os.path.splitext(self.input_file)[-1].replace('.',''))
        logger.info(
            'Initializing dataframe from input file: %s with detected format: %s. May take time to load.',
            self.input_file,
            input_fmt,
        )

        if input_fmt.endswith("xlsx"):
            self.df: pd.DataFrame = pd.read_excel(self.input_file)
        elif input_fmt.endswith("csv"):
            self.df: pd.DataFrame = pd.read_csv(self.input_file)
        elif input_fmt.endswith("ods"):
            self.df: pd.DataFrame = pd.read_excel(self.input_file, engine='odf')
        elif input_fmt.endswith("json"):
            self.df: pd.DataFrame = pd.read_json(self.input_file, orient='index')
        elif input_fmt.endswith("xml"):
            self.df: pd.DataFrame = pd.read_xml(self.input_file)
        else:
            raise ValueError("Unsupported file type for input. Please use .xlsx, .csv, .json or .xml")
       
        self.column_headers = list(self.df.columns.values)
        self.original_column_headers = list(self.column_headers)
        if len(set(self.column_headers)) != len(self.original_column_headers):
            raise ValueError("Column headers contain duplicates.")
        
        if self.column_sensitivity is True:
            self.column_headers = [str(header).lower() for header in self.column_headers]
            self.date_headers = [str(header).lower() for header in self.date_headers] if self.date_headers is not None else None
            if len(set(self.column_headers)) != len(self.original_column_headers):
                raise ValueError("Column headers contain duplicates after applying case sensitivity.")
            self.df.columns = self.column_headers

        if self.date_headers is not None:
            self.df[self.date_headers] = self.df[self.date_headers].map(lambda x: pd.to_datetime(x,format='mixed'))