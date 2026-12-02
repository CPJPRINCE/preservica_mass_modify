import logging
from getpass import getpass

from pyPreservica import AdminAPI, EntityAPI, RetentionAPI, UploadAPI, WorkflowAPI

try:
    import keyring
    from keyring.errors import KeyringError
except ImportError:
    keyring = None

logger = logging.getLogger(__name__)

class PreservicaAuth:
    def __init__(self, server: str | None,
                 username: str | None,
                 password: str | None = None,
                 tenant: str | None = None,
                 credentials_file: str | None = None,
                 use_keyring: bool = False,
                 save_password_to_keyring: bool = False, 
                 keyring_service: str = "preservica_modify", 
                 manager_username: str | None = None,
                 manager_password: str | None = None):
        
        self.server: str | None = server
        self.username: str | None = username
        self.password: str | None = password
        self.tenant: str | None = tenant
        self.credentials_file: str | None = credentials_file
        self.use_keyring: bool = use_keyring
        self.save_password_to_keyring: bool = save_password_to_keyring
        self.manager_username: str | None = manager_username
        self.manager_password: str | None = manager_password
        self.keyring_service: str = keyring_service
        self.entity: EntityAPI
        self.retention: RetentionAPI
        self.upload: UploadAPI
        self.workflow: WorkflowAPI
        self.admin: AdminAPI

    def _keyring_entry_name(self) -> str:
        tenant = self.tenant or "default"
        server = self.server or "default-server"
        return f"{self.keyring_service}:{server}:{tenant}"

    def _get_password_from_keyring(self, username) -> str | None:
        if not self.use_keyring:
            return None
        if keyring is None:
            raise RuntimeError("keyring package is not installed. Install with: pip install keyring")
        if not username or not self.server:
            return None
        try:
            return keyring.get_password(self._keyring_entry_name(), str(username))
        except KeyringError as e:
            logger.warning("Unable to read password from keyring: %s", e)
            return None
        
    def _set_password_in_keyring(self, username: str, password: str) -> None:
        if not self.save_password_to_keyring:
            return
        if keyring is None:
            raise RuntimeError("keyring package is not installed. Install with: pip install keyring")
        if not self.username or not self.server:
            return
        try:
            keyring.set_password(self._keyring_entry_name(), str(username), password)
            logger.info("Password saved to keyring.")
        except KeyringError as e:
            logger.warning("Unable to save password to keyring: %s", e)

    def login_preservica(self) -> None:
        """
        Logs into Preservica. Either through manually logging in.
        """
        try:
            if self.credentials_file:
                logger.info('Using credentials file.')
                self.entity = EntityAPI(credentials_path=self.credentials_file)
                self.retention = RetentionAPI(credentials_path=self.credentials_file)
                self.upload = UploadAPI(credentials_path=self.credentials_file)
                self.workflow = WorkflowAPI(credentials_path=self.credentials_file)
                self.admin = AdminAPI(credentials_path=self.credentials_file)
                logger.info('Successfully logged into Preservica Server %s, as user: %s', self.server, self.username)
                return
                        
            def _check_password(username: str, password: str | None):

                if None in (username, self.server):
                    raise ValueError('A Username or Server has not been provided... Please try again...')

                if password is None:
                    password = self._get_password_from_keyring(username)

                if password is None:
                    password = getpass(prompt=f"Please enter your password for Preservica for {username}: ")
                    if self.save_password_to_keyring is True:
                        self._set_password_in_keyring(username, password)

                if password is not None:
                    return password
                else:
                    raise ValueError('Password not provided and could not be retrieved from keyring. Please try again...')

            if self.username:
                self.password = _check_password(self.username, self.password)

            if self.manager_username:
                self.manager_password = _check_password(self.manager_username, self.manager_password)

            self.entity = EntityAPI(username=str(self.username),
                                    password=str(self.password),
                                    server=str(self.server), 
                                    tenant=str(self.tenant) if self.tenant else None)
            self.retention = RetentionAPI(username=str(self.username),
                                          password=str(self.password),
                                          server=str(self.server), 
                                          tenant=str(self.tenant) if self.tenant else None)
            self.upload = UploadAPI(username=str(self.username), 
                                    password=str(self.password),
                                    server=str(self.server), 
                                    tenant=str(self.tenant) if self.tenant else None)
            self.workflow = WorkflowAPI(username=str(self.username), 
                                        password=str(self.password),
                                        server=str(self.server), 
                                        tenant=str(self.tenant) if self.tenant else None)
            self.admin = AdminAPI(username=str(self.username), 
                                  password=str(self.password),
                                  server=str(self.server), 
                                  tenant=str(self.tenant) if self.tenant else None)
            logger.info('Successfully logged into Preservica Server %s, as user %s', self.server, self.username)
        except Exception as e:
            logger.error('Failed to login to Preservica Server %s as user %s', self.server, self.username, exc_info=e)
            raise

    def test_login(self):
        """
        Test Login function, to ensure credentials are correct before running main.
        """
        try:
            self.login_preservica()
            logger.info('Login successful: %s as %s', self.server, self.username)
        except Exception as e:
            logger.error('Login failed: %s as %s', self.server, self.username, exc_info=e)
            raise
