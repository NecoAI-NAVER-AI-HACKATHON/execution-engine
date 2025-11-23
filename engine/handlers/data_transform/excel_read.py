from typing import Any, Dict, List

import pandas as pd

from engine.helpers.logger import logger
from engine.services.spreadsheet_reader import SpreadSheetReaderClient


async def handler_datatransform_excel_read(job: Dict[str, Any]) -> List[Dict[str, Any]]:
    job_id = job.get("job_id", "unknown")
    payload = job.get("payload", {}) or {}
    spreadsheet_id = payload.get("spreadsheetId")
    range_name = payload.get("rangeName")

    logger.info(f"Handler Excel Read invoked (job id {job_id})")
    client = SpreadSheetReaderClient(spreadsheet_id=spreadsheet_id)
    try:
        rows = client.parse2json(range_name)
        rows = rows[:2]  # take 2 rows for demo
        # change timestamp columns to ISO format strings
        for row in rows:
            for k, v in row.items():
                if isinstance(v, pd.Timestamp):
                    row[k] = v.isoformat()
        return rows
    except Exception as e:
        logger.error(f"Error fetching spreadsheet values: {e}")
        return []
