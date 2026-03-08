"""
BRC Shop Location Contacts Sync DAG

Periodically syncs shop location contact data from Car Maintenance to BRC.
Runs every 20 minutes with incremental updates.

Source: Car_Maintenance_DEV.shp_SHOP_LOCATIONS_CONTACTS
Target: brc.shop_location_contacts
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
    dag_id="brc_shop_location_contacts_sync",
    default_args=default_args,
    description="Sync Car Maintenance shop contacts to BRC (Car_Maintenance.shp_SHOP_LOCATIONS_CONTACTS → brc.shop_location_contacts)",
    schedule=timedelta(minutes=20),
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["brc", "sync", "shop-contacts", "car-maintenance"],
)
def brc_shop_location_contacts_sync_dag():
    """
    Sync Car_Maintenance.shp_SHOP_LOCATIONS_CONTACTS to brc.shop_location_contacts.
    
    Filters for STATUS = 'Active' contacts only.
    Handles incremental updates based on LastModifiedDate.
    Uses SQL MERGE pattern with composite key (shop_location_id, email).
    """

    @task(task_id="sync_shop_location_contacts")
    def sync_shop_location_contacts():
        """Sync Car_Maintenance.shp_SHOP_LOCATIONS_CONTACTS → brc.shop_location_contacts"""
        import sys
        from pathlib import Path
        
        # Add pipeline src to path
        pipeline_src = Path(__file__).parent.parent.parent / "src"
        sys.path.insert(0, str(pipeline_src))
        
        from db_pipeline.sync import sync_shop_location_contacts as sync_module
        
        sync_module.main()
        return "shop_location_contacts_sync_complete"

    # Execute sync task
    sync_shop_location_contacts()


# Instantiate the DAG
brc_shop_location_contacts_dag = brc_shop_location_contacts_sync_dag()
