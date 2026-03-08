"""
BRC Contacts Sync DAG

Periodically syncs contact data from Salesforce to BRC.
Runs every 15 minutes with incremental updates.

Source: SalesForceProdAll.dbo.Contact
Target: brc.contacts
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag, task


default_args = {
    "owner": "aitx",
    #"retries": 2,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="brc_contacts_sync",
    default_args=default_args,
    description="Sync Salesforce contacts to BRC (SalesForceProdAll.dbo.Contact → brc.contacts)",
    schedule=timedelta(minutes=15),
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["sync", "contacts", "fms", "salesforce", "brc"],
)
def brc_contacts_sync_dag():
    """
    Sync SalesForceProdAll.Contact data to brc.contacts table.
    
    Handles incremental updates based on LastModifiedDate.
    Uses SQL MERGE pattern for efficient bulk upsert.
    """

    @task(task_id="sync_contacts")
    def sync_contacts():
        """Sync SalesForceProdAll.dbo.Contact → brc.contacts"""
        import sys
        from pathlib import Path
        
        # Add pipeline src to path
        pipeline_src = Path(__file__).parent.parent.parent / "src"
        sys.path.insert(0, str(pipeline_src))
        
        from db_pipeline.sync import sync_contacts as sync_module
        
        sync_module.main()
        return "contacts_sync_complete"

    # Execute sync task
    sync_contacts()


# Instantiate the DAG
brc_contacts_dag = brc_contacts_sync_dag()
