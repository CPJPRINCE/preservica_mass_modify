
import datetime
import logging
import os
from collections import defaultdict
from collections.abc import Hashable
from copy import deepcopy
from typing import Any

import pandas as pd
from lxml import etree
from pyPreservica import AdminAPI

from preservica_modify.common import _cell, check_nan

logger = logging.getLogger(__name__)

class DescriptiveMetadataHandler:
    admin: AdminAPI
    df: pd.DataFrame
    xml_files: list[dict[str, Any]]
    metadata_flag: str|None
    blank_override: bool
    xnames: list[str]
    column_sensitivity: bool
    schema_list: list[str]
    
    def __init__(self, metadata_dir: str, column_headers: list[str]):
        self.metadata_dir: str = metadata_dir
        self.column_headers: list[str] = column_headers

    def init_schema_list(self) -> list[str]:
        """
        Retrieves the schema locations from the XML files in the metadata directory.
        Returns a list of schema locations.
        """
        try:
            schema_list: list[str] = []
            for file in os.scandir(self.metadata_dir): # pylint: disable=consider-using-with
                if file.name.endswith('.xml'):
                    path = os.path.join(self.metadata_dir, str(file.name))
                    try:
                        xml_file = etree.parse(path)
                    except etree.XMLSyntaxError as exc:
                        raise ValueError(f'Failed to parse XML file at path: {path}') from exc
                    except FileNotFoundError as exc:
                        raise FileNotFoundError(f'XML file not found at path: {path}') from exc
                    schema = xml_file.getroot().attrib.get('{http://www.w3.org/2001/XMLSchema-instance}schemaLocation')
                    schema_list.append(str(schema))
            return schema_list
        except Exception as e:
            logger.error('An error occurred while initializing schema list', exc_info=e)
            raise

    def init_generate_descriptive_metadata(self, remote_xmls: bool = False) -> list[dict[str, Any]]:
        """
        Initialises the descriptive metadata by parsing the XML files in the metadata directory, generating a list of the elements and their namespaces, and comparing them against the column headers in the spreadsheet to filter out non-matching data.
        Returns the matching elements for use in generating descriptive metadata.
        """
        try:
            xml_templates = []
            if remote_xmls:
                for xml_doc in self.admin.xml_documents():
                    if xml_doc.get("DocumentType") != "MetadataTemplate":
                        continue
                    name = xml_doc.get("Name")
                    schema_uri = xml_doc.get("SchemaUri")
                    if not schema_uri:
                        raise ValueError(f'SchemaUri not found for XML document: {name}')
                    xml = self.admin.xml_document(schema_uri)
                    if not xml:
                        raise ValueError(f'Failed to retrieve XML document for SchemaUri {schema_uri}')
                    tree = etree.fromstring(xml.encode('utf-8')).getroottree()
                    xml_templates.append((name, tree))
            else:
                for file in os.scandir(self.metadata_dir):
                    if file.name.endswith('.xml'):
                        try:
                            tree = etree.parse(file.path)
                            xml_templates.append((file.path, tree))
                        except etree.XMLSyntaxError as exc:
                            raise ValueError(f'Failed to parse XML file at path: {file.path}') from exc
                        except FileNotFoundError as exc:
                            raise FileNotFoundError(
                                f'XML file not found at path: {file.path}'
                            ) from exc

            xml_files: list[dict[str, Any]] = []
            for name, xml_file in xml_templates:
                list_elms_xml: list[dict[str,Any]] = []
                # Generates info on the elements of the XML files in the Metadata directory.
                # Composed as a list of dictionaries.

                root_element = etree.QName(xml_file.find('.'))
                root_element_ln = root_element.localname
                root_element_ns = root_element.namespace
                elements_list = []
                for elem in xml_file.findall('.//'):
                    elem_path = xml_file.getelementpath(elem)
                    elem = etree.QName(elem)
                    elem_ln = elem.localname
                    elem_ns = elem.namespace
                    elem_ln_path = elem_path.replace(f"{{{elem_ns}}}", root_element_ln + ":")
                    elements_list.append({"Name": root_element_ln + ":" + elem_ln, "XName": f"{{{elem_ns}}}{elem_ln}", "Namespace": elem_ns, "Path": elem_ln_path})
                
                
                # Compares the column headers in the Spreadsheet against the headers. Filters out non-matching data.
                
                try:
                    for elem_dict in elements_list:
                        lookup_name = elem_dict.get('Name').lower() if self.column_sensitivity is True else elem_dict.get('Name')
                        lookup_path = elem_dict.get('Path').lower() if self.column_sensitivity is True else elem_dict.get('Path')
                        if lookup_name in self.column_headers or lookup_path in self.column_headers:
                            list_elms_xml.append({"Name": elem_dict.get('Name'),
                                                  "XName": elem_dict.get('XName'),
                                                  "Namespace": elem_dict.get('Namespace'),
                                                  "Path": elem_dict.get('Path')})
                except KeyError as exc:
                    raise KeyError(
                        'Key not found while comparing XML elements to column headers'
                    ) from exc
                except IndexError as e:
                    logger.warning('Index Error comparing XML elements to column headers for file %s: %s', name, e)
                if len(list_elms_xml) > 0:
                    xml_files.append({'data': list_elms_xml, 'local_name': root_element_ln, 'local_ns': root_element_ns, 'xml_file': name, 'xml_tree': xml_file})
                    logger.info(
                        'Matching columns found in spreadsheet for XML file: %s, added to metadata generation list.',
                        name,
                    )
                else:
                    logger.debug(
                        'No matching columns found in spreadsheet for XML file: %s, skipping this file for metadata generation.',
                        name,
                    )
            return xml_files
        except Exception as e:
            logger.error('An error occurred while generating descriptive metadata', exc_info=e)
            raise
    
    def generate_descriptive_metadata(self, idx: Hashable, xml_files: list[dict[str, Any]]) -> list[dict[str, etree._ElementTree|list[str|None]]]|None:
        """
        Generates the xml file based on the returned list of xml_files from the init_generate_descriptive_metadata function.

        :param idx: Pandas Index to lookup
        :param xml_file: Dictionary of XML files created as part of init 
        
        This version returns a list of dictionaries containing the XML tree and the XNames for each file, which can be used in the xml_merge function to merge the generated metadata with the original XML template. This allows for more flexible handling of multiple XML files and ensures that all relevant metadata is included in the final Opex manifest.
        """
        try:
            xml_list = []
            for xml_file in xml_files:
                xml_file: dict[str, Any]
                xml_data = xml_file.get('data')
                xnames: list[str|None] = []
                xnames = [x.get('XName') for x in xml_data if isinstance(x, dict)] if xml_data is not None else []                
                local_name = xml_file.get('local_name', None)
                local_ns = xml_file.get('local_ns', None)
                if local_name is None or local_ns is None:
                    logger.warning(
                        'Missing local_name or local_ns for XML file: %s, skipping XML generation for this file.',
                        xml_file.get("xml_file"),
                    )
                    continue
                if xml_data is None or len(xml_data) == 0:
                    logger.warning(
                        'No XML elements found for %s, skipping XML generation for this file.',
                        xml_file.get("xml_file"),
                    )
                    continue
                else:
                    xml_new = deepcopy(xml_file.get('xml_tree'))
                    #xml_new = etree.parse(str(xml_file.get('xml_file')))
                    if xml_new is None:
                        logger.warning(
                            'Failed to create XML tree for %s, skipping XML generation for this file.',
                            xml_file.get("xml_file"),
                        )
                        continue
                    for elem_dict in xml_data:
                        if not isinstance(elem_dict, dict):
                            logger.warning(
                                'Invalid element data for %s in file %s, skipping this element.',
                                elem_dict,
                                xml_file.get("xml_file"),
                            )
                            continue
                        name = elem_dict.get('Name')
                        path = elem_dict.get('Path')
                        elm_ns = elem_dict.get('Namespace')
                        if not isinstance(name, str) or not isinstance(path, str) or not isinstance(elm_ns, str):
                            logger.warning(
                                'Missing Name or Path or Namespace for element %s in file %s, skipping this element.',
                                elem_dict,
                                xml_file.get("xml_file"),
                            )
                            continue
                        lookup_name = name.lower() if self.column_sensitivity is True else name
                        lookup_path = path.lower() if self.column_sensitivity is True else path
                        if self.metadata_flag in {'exact'}:
                            val = check_nan(_cell(self.df, idx, lookup_path))
                        elif self.metadata_flag in {'flat'}:
                            val = check_nan(_cell(self.df, idx, lookup_name))
                        if pd.isnull(val) or val is None:
                            continue
                        if isinstance(val, datetime.datetime):
                            timestamp = pd.Timestamp(val)
                            if timestamp.tz is None:
                                timestamp = timestamp.round("ms")
                                val = timestamp.isoformat(timespec="milliseconds") + "Z"
                            else:
                                timestamp = timestamp.tz_convert("UTC").round("ms").tz_convert(timestamp.tz)
                                val = timestamp.isoformat(timespec="milliseconds")
                                if timestamp.utcoffset() == datetime.timedelta(0):
                                    val = val[:-6] + "Z"
                        if self.metadata_flag in {'exact'}:
                            n = path.replace(local_name + ":", f"{{{elm_ns}}}")
                            elem = xml_new.find(f'./{n}')
                            if elem is None:
                                logger.warning('XML element not found for path: %s in %s.', (n, path), xml_file)
                                continue
                        elif self.metadata_flag in {'flat'}:
                            n = name.split(':')[-1]
                            elem = xml_new.find(f'.//{{{elm_ns}}}{n}')
                            if elem is None:
                                logger.warning('Element not found in XML for %s in %s.', (name, path), xml_file)
                                continue
                        if elem is not None:
                            elem.text = str(val)
                    xml_list.append({local_ns: xml_new, 'xnames': xnames})
            return xml_list
        except KeyError as exc:
            raise KeyError(f'Key not found during XML processing: {exc}') from exc
        except IndexError as e:
            logger.warning(
                'Index Error: %s. The input may have changed since the spreadsheet was generated; '
                'regenerate it to ensure the XML metadata matches.',
                e,
            )
            return None
        except Exception as e:
            logger.error('An unexpected error occurred during XML processing', exc_info=e)
            raise

    def xml_merge(self,
                  xml_a: etree._Element|etree._ElementTree,
                  xml_b: etree._Element|etree._ElementTree,
                  x_parent: etree._Element|etree._ElementTree|None = None,
                  disable_default_override: bool = False) -> etree._Element:
        """
        Merges two xml's together. xml_b overwrites xml_a, unless xml_b's element contains a blank value.
        If blank_override is set, blank value will override xml_a's element.

        :param xml_a: xml to merge into
        :param xml_b: xml to merge from
        :param x_parent: xml parent, only use for recursion
        """
        a_root = xml_a.getroot() if isinstance(xml_a, etree._ElementTree) else xml_a
        b_root = xml_b.getroot() if isinstance(xml_b, etree._ElementTree) else xml_b

        if a_root is None or b_root is None:
            raise ValueError('One of the XML roots is None, cannot merge.')
        occurences = defaultdict(int)
        # Iterate over each child element in xml_b and merge into xml_a
        for b_child in b_root.findall('./'):
            index = occurences[b_child.tag]
            occurences[b_child.tag] += 1
            # Find the corresponding child element in xml_a
            a_child = a_root.findall('./' + b_child.tag)
            a_child = a_child[index] if index < len(a_child) else None
            #  If a matching child element is found in xml_a, we will update its text based on xml_b and blank_override rules.
            if a_child is not None:
                logger.debug('Found matching element in original XML for %s', b_child.tag)
                x_parent = None
                #  If a_child has text, we will consider updating it based on b_child's text and the blank_override setting.
                if a_child.text is not None:
                    if b_child.text and (b_child.tag in self.xnames or not disable_default_override is True):
                        logger.debug('Updating element: %s with value: %s', b_child.tag, b_child.text)
                        a_child.text = b_child.text
                    elif self.blank_override is True and b_child.tag in self.xnames and b_child.text is None:
                        logger.debug('Blank override enabled, updating element: %s with blank value', b_child.tag)
                        a_child.text = None
                    else:
                        logger.debug('Keeping existing value for element: %s with value: %s', b_child.tag, a_child.text)
                        a_child.text = a_child.text
                else:
                    if b_child.text:
                        logger.debug('Updating blank element: %s with value: %s', b_child.tag, b_child.text)
                        a_child.text = b_child.text
                    else:
                        logger.debug('Element: %s is blank in both XMLs, keeping as blank', b_child.tag)
            else:
                logger.debug('Element: %s not found in original XML, adding element with value: %s', b_child.tag, b_child.text)
                x_parent = a_root
                a_child = etree.SubElement(a_root,b_child.tag)
                if b_child.text:
                    logger.debug('Adding value for new element: %s with value: %s', b_child.tag, b_child.text)
                    a_child.text = b_child.text
                else:
                    logger.debug('New element: %s is blank, setting as blank', b_child.tag)
                    a_child.text = None
            if len(b_child) > 0:
                logger.debug('Element: %s has children, merging children elements', b_child.tag)
                self.xml_merge(a_child, b_child, x_parent, disable_default_override)
        logger.debug('Merged XML: %s', etree.tostring(xml_a))
        return a_root