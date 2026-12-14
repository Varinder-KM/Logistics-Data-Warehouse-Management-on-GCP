from datetime import timedelta
from airflow import DAG
from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateClusterOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(seconds=10)
}

hive_queries = {
    "creating_db": {
        "reference": {"project_id": "hhspark-cluster"},
        "placement": {"cluster_name": "logisticsdatacluster"},
        "hive_job": {
            "query_list": {
                "queries": [
                    "CREATE DATABASE IF NOT EXISTS logistic_db;"
                ]
            }
        }
    },

    "creating_stage_table": {
        "reference": {"project_id": "hhspark-cluster"},
        "placement": {"cluster_name": "logisticsdatacluster"},
        "hive_job": {
            "query_list": {
                "queries": [
                    """
                    CREATE EXTERNAL TABLE IF NOT EXISTS logistic_db.logistic_stage_tbl(
                        delivery_id INT,
                        delivery_date STRING,
                        origin STRING,
                        destination STRING,
                        vehicle_type STRING,
                        delivery_status STRING,
                        delivery_time STRING
                    )
                    ROW FORMAT DELIMITED
                    FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION 'gs://logistics_data_management/Input_data/'
                    TBLPROPERTIES ('skip.header.line.count'='1');
                    """
                ]
            }
        }
    },
    "creating_parallel_table": {
        "reference": {"project_id": "hhspark-cluster"},
        "placement": {"cluster_name": "logisticsdatacluster"},
        "hive_job": {
            "query_list": {
                "queries": [
                    """
                    CREATE EXTERNAL TABLE IF NOT EXISTS logistic_db.logistic_data_partitioned(
                        delivery_id INT,
                        origin STRING,
                        destination STRING,
                        vehicle_type STRING,
                        delivery_status STRING,
                        delivery_time STRING
                    )
                    PARTITIONED BY (delivery_date STRING)
                    STORED AS TEXTFILE;
                """
                    ]
                }
        }
    },
     "set_hive_properties_and_load_partitioned": {
        "reference": {"project_id": "hhspark-cluster"},
        "placement": {"cluster_name": "logisticsdatacluster"},
        "hive_job": {
            "query_list": {
                "queries": [
                    "set hive.exec.dynamic.partition = true;",
                    "set hive.exec.dynamic.partition.mode = nonstrict;",
                    """
                    INSERT INTO logistic_db.logistic_data_partitioned PARTITION(delivery_date) 
                    SELECT * FROM logistic_db.logistic_stage_tbl;
                    """
                ]
                }
        }
     }
}

dag = DAG(
    'hive_load_airflow_dag',
    default_args=default_args,
    description='Load logistics data into Hive on GCP Dataproc',
    schedule_interval=timedelta(days=1),
    start_date=days_ago(1),
    catchup=False
)

file_checker = GCSObjectsWithPrefixExistenceSensor(
                task_id = "file_checking",
                bucket = "logistics_data_management",
                prefix = "Input_data/logistics_",
                google_cloud_conn_id = "google_cloud_default",
                poke_interval=60,
                timeout=300,
                dag=dag
)

CLUSTER_CONFIG = {
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "e2-standard-2",
        "disk_config": {
            "boot_disk_type": "pd-balanced",
            "boot_disk_size_gb": 30
        }
    },
    "worker_config": {
        "num_instances": 0
    },
    "software_config": {
        "properties": {
            "dataproc:dataproc.allow.zero.workers": "true"
        }
    }
}

create_cluster = DataprocCreateClusterOperator(
                task_id = "creating_cluster_if_not_exists",
                project_id = "hhspark-cluster",
                cluster_name  = "logisticsdatacluster",
                region  = "us-east1",
                use_if_exists = True,
                cluster_config=CLUSTER_CONFIG,
                dag = dag

)

# Create DataBase If Not Exists

create_db = DataprocSubmitJobOperator(
            task_id = "Creating_database",
            job=hive_queries['creating_db'],
            region  = "us-east1",
            dag=dag
)

#Create Stage Table If not Exists
hive_stage_table = DataprocSubmitJobOperator(
            task_id = "Creating_stage_table",
            job=hive_queries['creating_stage_table'],
            region  = "us-east1",
            dag=dag
)


#Create Parallel Table If not Exists
hive_partitioned_table = DataprocSubmitJobOperator(
            task_id = "Creating_paralel_table",
            job=hive_queries['creating_parallel_table'],
            region  = "us-east1",
            dag=dag
)

#Create Parallel Table If not Exists
set_hive_properties_and_load_partitioned = DataprocSubmitJobOperator(
            task_id = "set_hive_properties_and_load_partitioned",
            job=hive_queries['set_hive_properties_and_load_partitioned'],
            region  = "us-east1",
            dag=dag
)

move_to_archive = GCSToGCSOperator(
                task_id = "move_to_archive",
                source_bucket = "logistics_data_management",
                source_object = "Input_data/logistics_*",
                destination_bucket = "logistics_data_management",
                destination_object = "archive_data/",
                move_object = True,
                gcp_conn_id = "google_cloud_default",
                dag = dag
)


file_checker >> create_cluster >> create_db >> hive_stage_table >> hive_partitioned_table >> set_hive_properties_and_load_partitioned >> move_to_archive