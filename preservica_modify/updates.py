"""
Updates Mixin for Preservica Mass Modify

Author: Christopher Prince
license: Apache License 2.0"
"""

import logging
import re
from collections.abc import Callable, Hashable
from enum import Enum
from typing import TYPE_CHECKING, Any, cast

import pandas as pd
from lxml import etree
from pyPreservica import (
    Entity,
    EntityAPI,
    EntityType,
    RetentionAPI,
    RetentionAssignment,
)

from preservica_modify.common import check_nan

logger = logging.getLogger(__name__)

class _Unset(Enum):
    VALUE = 0

class UpdatesMixin:

    TITLE_FIELD: str|None|_Unset
    DESCRIPTION_FIELD: str|None|_Unset
    SECURITY_FIELD: str|None|_Unset
    column_headers: list[str]
    dummy_flag: bool
    entity: EntityAPI
    retention: RetentionAPI
    policy_dict: dict
    blank_override: bool
    move_flag: bool
    delete_flag: bool
    df: pd.DataFrame
    manager_username: str
    manager_password: str
    credentials_file: str
    disable_default_override: bool

    if TYPE_CHECKING:
        move_lookup: Callable[[Hashable], str|None]
        delete_lookup: Callable[[Hashable], bool]
        xml_merge: Callable[[etree._Element | etree._ElementTree,
                             etree._Element | etree._ElementTree,
                             etree._Element | etree._ElementTree | None,
                             bool],
                             etree._Element]

    def xip_update(self, ent: Entity, title: str|None|_Unset = _Unset.VALUE, description: str|None|_Unset = _Unset.VALUE, security: str|None|_Unset = _Unset.VALUE):
        try:
            if title != ent.title and title is not _Unset.VALUE and self.TITLE_FIELD in self.column_headers:
                if title is None or check_nan(title) is None:
                    logger.info('Title for %s is blank, this cannot be updated', ent.reference)
                else: 
                    logger.info("Updating %s Title from %s to %s", ent.reference, ent.title, title)
                    if self.dummy_flag is False:
                        ent.title = title
                        self.entity.save(cast(Any, ent))
            else:
                logger.info("No update required for %s Title", ent.reference)
            if description != ent.description and description is not _Unset.VALUE and self.DESCRIPTION_FIELD in self.column_headers:
                if (description is None or check_nan(description) is None) and self.blank_override is True:
                    logger.info('Updating Description for %s to blank', ent.reference)
                    if self.dummy_flag is False:
                        ent.description = ""
                        self.entity.save(cast(Any, ent))
                elif (description is None or check_nan(description) is None) and self.blank_override is False:
                    logger.info('Description for %s is blank, override is not set - not updating', ent.reference)
                else:
                    logger.info("Updating %s Description from %s to %s", ent.reference, ent.description, description)
                    if self.dummy_flag is False:
                        ent.description = str(description)
                        self.entity.save(cast(Any, ent))
            else:
                logger.info("No update required for %s Description", ent.reference)
            if security != ent.security_tag and security is not _Unset.VALUE and self.SECURITY_FIELD in self.column_headers:
                if security is None or check_nan(security) is None:
                    logger.info("Security Tag for %s is blank, this cannot be updated", ent.reference)
                else:
                    logger.info("Updating %s Security Tag from %s to %s", ent.reference, ent.security_tag, security)
                    if self.dummy_flag is False:
                        self.entity.security_tag_async(ent, security)
        except Exception as e:
            logger.error("An unexpected error occurred during update for entity: %s", ent.reference, exc_info=e)
            raise
    
    def ident_update(self, ent: Entity, ident_dict: dict|None):
        if ident_dict is None:
            return
        try:
            xip_idents = self.entity.identifiers_for_entity(ent)
            for items in ident_dict.items():
                key_name = items[0]
                ident = items[1]
                if ident is not None:
                    if any(x[0] for x in xip_idents if x[0] == key_name):
                        old_ident = next(x[1] for x in xip_idents if x[0] == key_name)
                        logger.info("Updating %s Updating identifier %s to: %s", ent.reference, (key_name, old_ident), (key_name, ident))
                        if self.dummy_flag is False:
                            self.entity.update_identifiers(ent,key_name,str(ident))
                    else: 
                        logger.info("Updating %s Adding identifier: %s", ent.reference, (key_name, ident))
                        if self.dummy_flag is False:
                            self.entity.add_identifier(ent,key_name,str(ident))
                else:
                    if self.blank_override is True:
                        if any(x[0] for x in xip_idents if x[0] == key_name):
                            old_ident = next(x[1] for x in xip_idents if x[0] == key_name)
                            logger.info("Updating %s Deleting identifier %s", ent.reference, (key_name, old_ident))
                            if self.dummy_flag is False:
                                self.entity.delete_identifiers(ent,key_name,str(old_ident))
                        else:
                            pass
        except Exception as e:
            logger.error("An unexpected error occurred during identifier update for entity: %s", ent.reference, exc_info=e)
            raise
                    
    def retention_update(self, ent: Entity, retention_policy: str|None = None):
        try:
            if retention_policy is not None:
                assignments = self.retention.assignments(ent)
                policies = [policy for policy in self.policy_dict if policy.get('Name') == retention_policy]
                if len(policies) > 1:
                    logger.warning('Multiple Retention Policies found for reference: %s, taking no action.', ent.reference)
                elif len(policies) == 1:
                    policy_ref = policies[0].get('Reference', None)
                    policy_name = policies[0].get('Name', None)
                    if policy_ref is None:
                        raise LookupError(
                            f'Retention policy reference not found for name: {retention_policy}'
                        )
                    for ass in assignments:
                        if not isinstance (ass, RetentionAssignment):
                            raise TypeError(f'Expected RetentionAssignment, got: {type(ass)}')
                        logger.info("Updating %s Removing retention policy: %s", ent.reference, ass.policy_reference)
                        if self.dummy_flag is False:
                            self.retention.remove_assignments(ass)
                    logger.info("Updating %s Adding retention policy: %s", ent.reference, (policy_ref, policy_name))
                    if self.dummy_flag is False:
                        self.retention.add_assignments(ent,self.retention.policy(policy_ref))
                elif len(policies) == 0:
                    raise LookupError(f'Retention policy not found for name: {retention_policy}')

            elif retention_policy is None and self.blank_override is True:
                assignments = list(self.retention.assignments(ent))
                if len(assignments) > 0:
                    for ass in assignments:
                        if not isinstance(ass, RetentionAssignment):
                            logger.warning("Object is not a RetentionAssignment: %s", ass)
                            continue
                        logger.info("Updating %s Removing Retention Policy: %s", ent.reference, ass.policy_reference)
                        if self.dummy_flag is False:
                            self.retention.remove_assignments(ass)
            else:
                pass            
        except Exception as e:
            logger.error("An unexpected error occurred during retention update for entity: %s", ent.reference, exc_info=e)
            raise
                    
    def xml_update(self, ent: Entity, ns: str, xml_new: etree._ElementTree):
        """
        Makes the call on Preservica's API using pyPreservica to update, remove or add metadata from given entity.

        The namespace must also be passed - this is retrieved automatically. 

        :param e: Entity to act upon
        :param ns: Namespace of XML being updated
        """
        try:
            ent_meta = self.entity.metadata_for_entity(ent, ns)
            # Check if metadata exists for the entity
            if ent_meta is None:
                xml_to_upload = etree.tostring(xml_new)
                logger.info("Updating %s Adding Metadata for: %s", ent.reference, ns)
                logger.debug('New XML Metadata: %s', xml_to_upload)
                if self.dummy_flag is False:
                    self.entity.add_metadata(cast(Any, ent), ns, xml_to_upload.decode('utf-8'))
            # Metadata exists, merge and update
            else:
                xml_to_upload = etree.tostring(self.xml_merge(etree.fromstring(ent_meta), xml_new, None, self.disable_default_override))
                logger.info("Updating %s Updating Metadata for: %s", ent.reference, ns)
                logger.debug('Updated XML Metadata: %s', xml_to_upload)
                if self.dummy_flag is False:
                    self.entity.update_metadata(cast(Any, ent), ns, xml_to_upload.decode('utf-8'))
        except Exception as e:
            logger.error("An unexpected error occurred during XML update for entity: %s", ent.reference, exc_info=e)
            raise

    def move_update(self, idx: int, ent: Entity):
        """
        Uses the pandas index to retrieve data from the "Move To" column. Initiates a move. 

        :param idx: Pandas Index to lookup
        :param ent: Entity to act upon
        """
        if self.move_flag is True:
            dest = self.move_lookup(idx)
            if dest is not None:
                if re.search("^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$", dest):
                    dest_folder = self.entity.folder(dest)
                    logger.info('Moving Entity: %s, %s, to: %s, %s', ent.reference, ent.title, dest_folder.reference, dest_folder.title)
                    if self.dummy_flag is False:
                        self.entity.move_async(entity=ent, dest_folder=dest_folder)
                else:
                    raise ValueError(
                        f'Reference: {ent.reference} in "Move To" is formatted incorrectly: {dest}'
                    )

    def delete_update(self, idx: Hashable, ent: Entity):
        """
        Uses the pandas index to retrieve data from the "Delete" column. If True initiates a Delete.
        Requires use of a .credentials file.

        Delete Flag must also be set.
        """
        try:
            if self.delete_flag is True:
                delete_conf = self.delete_lookup(idx)
                if delete_conf is True and (self.manager_username or self.credentials_file):
                    if ent.entity_type == EntityType.ASSET:
                        logger.info('Deleting Asset: %s', ent.reference)
                        if self.dummy_flag is False:
                            self.entity.delete_asset(self.entity.asset(ent.reference),"Deleted by Preservica Mass Modify","Deleted by Preservica Mass Modify", self.credentials_file)
                            # Need to make push to PyPreservica
                            # self.entity.delete_asset(self.entity.asset(ent.reference),"Deleted by Preservica Mass Modify","Deleted by Preservica Mass Modify", self.credentials_file, self.manager_username, self.manager_password)
                        return True
                    elif ent.entity_type == EntityType.FOLDER:
                        logger.info('Deleting Folder: %s', ent.reference)
                        if self.dummy_flag is False:
                            self.entity.delete_folder(self.entity.folder(ent.reference),"Deleted by Preservica Mass Modify","Deleted by Preservica Mass Modify", self.credentials_file)
                            # Need to make push to PyPreservica
                            # self.entity.delete_folder(self.entity.folder(ent.reference),"Deleted by Preservica Mass Modify","Deleted by Preservica Mass Modify", self.credentials_file,  self.manager_username, self.manager_password)
                        return True
                if delete_conf is True:
                    raise PermissionError('Delete requested but no manager username or credentials file provided.')
            else:
                return False
        except Exception as e:
            logger.error("An unexpected error occurred during delete update for entity: %s", ent.reference, exc_info=e)
            raise

    def delete_metadata_update(self, ent: Entity, schema: str):
        """
        Initiates a Delete Metadata action on the given entity for the specified schema.
        """
        try:
            logger.info('Deleting metadata for Entity: %s, %s, Schema: %s', ent.reference, ent.title, schema)
            if self.dummy_flag is False:
                self.entity.delete_metadata(ent, schema)
        except Exception as e:
            logger.error("An unexpected error occurred during delete metadata update for entity: %s", ent.reference, exc_info=e)
            raise

    def delete_all_metadata_update(self, ent: Entity):
        """
        Initiates a Delete All Metadata action on the given entity.
        """
        try:
            logger.info('Deleting all metadata for Entity: %s, %s', ent.reference, ent.title)
            if self.dummy_flag is False:
                for schema in set(ent.metadata.values()):
                    self.entity.delete_metadata(ent, schema)
        except Exception as e:
            logger.error("An unexpected error occurred during delete all metadata update for entity: %s", ent.reference, exc_info=e)
            raise
