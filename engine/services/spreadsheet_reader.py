from googleapiclient.discovery import build
from google.oauth2 import service_account
from typing import List, Optional

from engine.configs.base import (
    PROJECT_ID,
    PRIVATE_KEY_ID,
    PRIVATE_KEY,
    CLIENT_EMAIL,
    CLIENT_ID,
    CLIENT_X509_CERT_URL,
)

DEFAULT_SERVICE_ACCOUNT_FILE = 'engine/configs/neco-ai.json'
DEFAULT_SCOPES = ['https://www.googleapis.com/auth/spreadsheets.readonly']


class SpreadSheetReaderClient:
    """Simple Google Sheets reader client.

    Wraps the minimal auth/build and provides convenience methods to fetch
    sheet values and count rows. The class uses the same defaults as the
    original module.
    """

    def __init__(
        self,
        service_account_file: Optional[str] = None,
        scopes: Optional[List[str]] = None,
        spreadsheet_id: Optional[str] = None,
    ) -> None:
        self.service_account_file = service_account_file or DEFAULT_SERVICE_ACCOUNT_FILE
        self.scopes = scopes or DEFAULT_SCOPES
        self.spreadsheet_id = spreadsheet_id

        # Initialize credentials and sheets API client
        cred_info = {
            "type": "service_account",
            "project_id": PROJECT_ID,
            "private_key_id": PRIVATE_KEY_ID,
            "private_key": PRIVATE_KEY,
            "client_email": CLIENT_EMAIL,
            "client_id": CLIENT_ID,
            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
            "token_uri": "https://oauth2.googleapis.com/token",
            "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
            "client_x509_cert_url": CLIENT_X509_CERT_URL,
            "universe_domain": "googleapis.com",
        }

        self._creds = service_account.Credentials.from_service_account_info(
            cred_info, scopes=self.scopes
        )
        self._service = build('sheets', 'v4', credentials=self._creds)
        self._sheet = self._service.spreadsheets()

    def fetch_values(self, range_name: Optional[str] = None) -> List[List[str]]:
        """Fetch values from the spreadsheet.

        If range_name is provided, it will be passed to the API; otherwise
        the API call will request the spreadsheet without an explicit range
        (same behavior as original code).
        Returns a list of rows (each row is a list of strings). On error,
        the exception is raised for the caller to handle.
        """
        try:
            if range_name:
                result = (
                    self._sheet.values()
                    .get(spreadsheetId=self.spreadsheet_id, range=range_name)
                    .execute()
                )
            else:
                result = self._sheet.get(spreadsheetId=self.spreadsheet_id).execute()
            values = result.get("values", [])
            return values
        except Exception:
            # Re-raise to keep error handling explicit for callers
            raise

    def total_rows(self, range_name: Optional[str] = None) -> int:
        """Return the number of rows in the fetched values (0 if none)."""
        values = self.fetch_values(range_name)
        return len(values)

    def parse2json(self, range_name: Optional[str] = None) -> List[dict]:
        """Parse the fetched values into a list of dictionaries.

        The first row is treated as headers; subsequent rows are mapped
        to these headers. Missing values are set to None.
        """
        values = self.fetch_values(range_name)
        if not values or len(values) < 2:
            return []

        headers = values[0]
        data_rows = values[1:]

        result = []
        for row in data_rows:
            row_dict = {
                headers[i]: row[i] if i < len(row) else None
                for i in range(len(headers))
            }
            result.append(row_dict)

        return result
