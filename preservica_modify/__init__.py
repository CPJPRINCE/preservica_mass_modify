"""
Preservica Mass Modify package definitions

Author: Christopher Prince
license: Apache License 2.0"
"""

from importlib import metadata

from preservica_modify.auth import PreservicaAuth
from preservica_modify.cli import create_parser, main, run_cli
from preservica_modify.common import (
    check_bool,
    check_nan,
    export_csv,
    export_json,
    export_ods,
    export_xl,
    export_xml,
)
from preservica_modify.pres_modify import PreservicaMassMod
from preservica_modify.pres_upload import PreservicaMassUpload
from preservica_modify.progress import configure_cli_logging

__author__ = "Christopher Prince (c.pj.prince@gmail.com)"
__license__ = "Apache License Version 2.0"

try:
    __version__ = metadata.version("preservica_mass_modify")
except metadata.PackageNotFoundError:
    __version__ = "0.0.0"
