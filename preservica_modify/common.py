"""
Common Library for Preservica Mass Modify

Author: Christopher Prince
license: Apache License 2.0"
"""

import argparse
import logging
import time
from collections.abc import Callable
from typing import Any, Literal

import pandas as pd

logger = logging.getLogger(__name__)

def _cell(df, idx: Any, column: str) -> Any:
    return df.at[idx, column]

def check_nan(value) -> Any|None:
    if str(value).lower() in {"nan","nat"}:
        value = None
    return value

def check_bool(value) -> bool:
    if str(value).lower() in {"true","1","yes"}:
        return True
    elif check_nan(value) in {None,"","false","0","no","nan","nat"}:
        return False
    else: 
        return False


def _write_with_permission_retries(
    write: Callable[[], None], output_filename: str, max_attempts: int = 3
) -> None:
    for attempt in range(1, max_attempts + 1):
        try:
            write()
            return
        except PermissionError as exc:
            if attempt == max_attempts:
                raise
            logger.warning(
                'Cannot write %s: %s; retrying in 10 seconds (attempt %s of %s).',
                output_filename,
                exc,
                attempt,
                max_attempts,
            )
            time.sleep(10)

def export_csv(df: pd.DataFrame, output_filename: str, sep: str = ",", index: bool = False):
    try:
        _write_with_permission_retries(
            lambda: df.to_csv(output_filename, index=index, sep=sep, encoding='utf-8'),
            output_filename,
        )
        logger.info("Saved to: %s", output_filename)
    except ModuleNotFoundError as exc:
        raise SystemExit('Pandas module not found; install it with: pip install pandas') from exc

def export_json(df: pd.DataFrame, output_filename: str, orient: Literal['index', 'records', 'split', 'columns', 'values','table']
 = 'index'):
    try:
        _write_with_permission_retries(
            lambda: df.to_json(output_filename, orient=orient, indent=4),
            output_filename,
        )
        logger.info("Saved to: %s", output_filename)
    except ModuleNotFoundError as exc:
        raise SystemExit('Pandas module not found; install it with: pip install pandas') from exc

def export_xml(df: pd.DataFrame, output_filename: str, index: bool = False):
    try:
        _write_with_permission_retries(
            lambda: df.to_xml(output_filename, index=index), output_filename
        )
        logger.info("Saved to: %s", output_filename)
    except ModuleNotFoundError as exc:
        raise SystemExit('lxml module not found; install it with: pip install lxml') from exc

def export_xl(df: pd.DataFrame, output_filename: str, index: bool = False):
    def write_file() -> None:
        with pd.ExcelWriter(output_filename, mode='w') as writer:
            df.to_excel(writer, index=index)

    try:
        _write_with_permission_retries(write_file, output_filename)
        logger.info("Saved to: %s", output_filename)
    except ModuleNotFoundError as exc:
        raise SystemExit('openpyxl module not found; install it with: pip install openpyxl') from exc

def export_ods(df: pd.DataFrame, output_filename: str, index: bool = False):
    def write_file() -> None:
        with pd.ExcelWriter(output_filename, engine='odf', mode='w') as writer:
            df.to_excel(writer, index=index)

    try:
        _write_with_permission_retries(write_file, output_filename)
        logger.info("Saved to: %s", output_filename)
    except ModuleNotFoundError as exc:
        raise SystemExit('odfpy module not found; install it with: pip install odfpy') from exc

def server_helper(server_str: str) -> str:
    if server_str.startswith("https://"):
        return server_str.replace("https://", "", 1)
    if server_str.startswith("http://"):
        return server_str.replace("http://", "", 1)
    return server_str

def fmthelper(x: str):
    x = x.lower()
    if x in ('xlsx', 'xlsm', 'xltx', 'xltm', 'xlsb', 'xls', 'excel', 'xl'):
        x = 'xlsx'
    if x in ('csv', 'txt', 'comma', 'comma_separated', 'c'):
        x = 'csv'
    if x in ('json', 'jsn', 'j'):
        x = 'json'
    if x in ('ods', 'open_document_spreadsheet', 'o'):
        x = 'ods'
    if x in ('xml', 'html', 'htm'):
        x = 'xml'
    if x in ('dict','dictionary', 'd'):
        x = 'dict'
    if x not in ('xlsx', 'csv', 'json', 'ods', 'xml', 'dict'):
        raise argparse.ArgumentTypeError(f"Invalid format specified: {x}. Valid options are Excel (xlsx), CSV (csv), JSON (json), ODS (ods), XML (xml), or Dictionary (dict).")
    return x.lower()

def metadata_helper(x: str):
    x = x.lower()
    if x in ('e', 'exact'):
        x = 'exact'
    if x in ('f', 'flat'):
        x = 'flat'
    if x not in ('exact', 'flat'):
        raise argparse.ArgumentTypeError(f"Invalid metadata handling method: {x}. Valid options are 'exact' or 'flat'.")
    return x.lower()