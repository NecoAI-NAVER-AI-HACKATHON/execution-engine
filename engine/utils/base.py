import os
from dotenv import load_dotenv
from typing import Any, Dict, List

from engine.helpers.logger import logger
from engine.helpers.database_client import PostgresClient

load_dotenv()


def load_workflow_from_database(
    db_client: PostgresClient, workflow_id: str
) -> Dict[str, Any]:
    try:
        workflow = db_client.fetchone(
            "SELECT system_json FROM system_execution WHERE id = %s;",
            (workflow_id,),
        )
    except Exception as e:
        raise RuntimeError(f"Failed to load workflow from database: {e}")
    wf = workflow[0] if workflow else None
    # build helper maps
    nodes = {n["name"]: n for n in wf.get("nodes", [])}
    # parse connections: workflow.json format uses connections array of objects with "main" arrays etc.
    conn_map: Dict[str, List[str]] = {}
    for conn in wf.get("connections", []):
        main = conn.get("main", [])
        for group in main:
            for edge in group:
                src = edge.get("sourceNode")
                tgt = edge.get("targetNode")
                # append mapping
                conn_map.setdefault(src, []).append(tgt)
        # ignore sub connections for now or store separately if needed
    # precompute reverse mapping (target -> list of sources)
    rev = {}
    for s, tgts in conn_map.items():
        for t in tgts:
            rev.setdefault(t, []).append(s)
    logger.info("Successfully loaded workflow from database.")
    return {
        "raw": wf,
        "nodes": nodes,
        "connections": conn_map,
        "sources_by_target": rev,
    }


# if __name__ == "__main__":
#     # Minimal demonstration (edit workflow_id to match your local environment)
#     workflow_id = "ab9d7305-d11a-419e-8216-f1727534adb7"
#     db_client = PostgresClient(dsn="your_dsn_here")  # Replace with your actual DSN
#     workflow = load_workflow_from_database(db_client, workflow_id)
#     print(workflow)
