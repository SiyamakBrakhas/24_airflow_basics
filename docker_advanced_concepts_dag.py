"""
Docker Advanced Concepts DAG - Demonstrates advanced Airflow features in Docker environment
"""

from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.dummy import DummyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import random
import json

# Default arguments
default_args = {
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

# Define the DAG
with DAG(
    'docker_advanced_concepts_dag',
    default_args=default_args,
    description='Advanced Airflow concepts in Docker environment',
    schedule='0 12 * * *',  # Run daily at noon (cron expression)
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['tutorial', 'advanced', 'docker'],
) as dag:

    # Start task
    start = DummyOperator(
        task_id='start_pipeline',
    )

    # Create a temporary table for this demo
    create_demo_table = PostgresOperator(
        task_id='create_demo_table',
        postgres_conn_id='postgres_default',
        sql='''
        DROP TABLE IF EXISTS docker_demo_data;
        CREATE TABLE docker_demo_data (
            id SERIAL PRIMARY KEY,
            container_id VARCHAR(100),
            data_value INTEGER,
            category VARCHAR(50),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        ''',
    )

    # Generate data with container information
    def generate_container_data(**context):
        """Generate data with container and execution context"""
        import socket
        import os
        
        container_id = socket.gethostname()
        execution_date = context['ds']
        
        # Generate random data
        data_points = []
        for i in range(10):
            data_point = {
                'container_id': container_id,
                'data_value': random.randint(1, 1000),
                'category': random.choice(['A', 'B', 'C']),
                'execution_date': execution_date,
                'sequence': i + 1
            }
            data_points.append(data_point)
        
        print(f"Generated {len(data_points)} data points in container {container_id}")
        
        # Save to XCom for next task
        return {
            'container_id': container_id,
            'data_points': data_points,
            'total_count': len(data_points),
            'generation_timestamp': datetime.now().isoformat()
        }

    generate_data_task = PythonOperator(
        task_id='generate_container_data',
        python_callable=generate_container_data,
    )

    # Insert data into database
    def insert_data_to_db(**context):
        """Insert generated data into PostgreSQL database"""
        # Pull data from previous task
        generated_data = context['task_instance'].xcom_pull(task_ids='generate_container_data')
        
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Insert each data point
        insert_count = 0
        for data_point in generated_data['data_points']:
            hook.run(
                """
                INSERT INTO docker_demo_data (container_id, data_value, category) 
                VALUES (%s, %s, %s)
                """,
                parameters=(
                    data_point['container_id'],
                    data_point['data_value'],
                    data_point['category']
                )
            )
            insert_count += 1
        
        print(f"Inserted {insert_count} records into database")
        
        # Return summary for next task
        return {
            'inserted_count': insert_count,
            'source_container': generated_data['container_id'],
            'insert_timestamp': datetime.now().isoformat()
        }

    insert_data_task = PythonOperator(
        task_id='insert_data_to_database',
        python_callable=insert_data_to_db,
    )

    # Branching logic based on data analysis
    def analyze_and_branch(**context):
        """Analyze data and decide which processing branch to take"""
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Get statistics from the database
        avg_value = hook.get_first("SELECT AVG(data_value) FROM docker_demo_data WHERE DATE(created_at) = %s", 
                                  parameters=(context['ds'],))[0]
        
        print(f"Average value for {context['ds']}: {avg_value}")
        
        # Branch based on average value
        if avg_value > 500:
            print("High average detected - routing to high_value_processing")
            return 'high_value_processing'
        else:
            print("Low average detected - routing to low_value_processing")
            return 'low_value_processing'

    branch_task = BranchPythonOperator(
        task_id='analyze_and_branch',
        python_callable=analyze_and_branch,
    )

    # High value processing branch
    high_value_processing = BashOperator(
        task_id='high_value_processing',
        bash_command='''
        echo "=== High Value Processing in Container $HOSTNAME ==="
        echo "Processing high-value data for {{ ds }}"
        echo "Applying advanced algorithms..."
        sleep 2
        echo "High-value processing completed successfully"
        echo "Results saved to: /opt/airflow/logs/high_value_results_{{ ds }}.txt"
        echo "High value processing completed at $(date)" > /opt/airflow/logs/high_value_results_{{ ds }}.txt
        ''',
    )

    # Low value processing branch
    low_value_processing = BashOperator(
        task_id='low_value_processing',
        bash_command='''
        echo "=== Low Value Processing in Container $HOSTNAME ==="
        echo "Processing low-value data for {{ ds }}"
        echo "Applying standard algorithms..."
        sleep 1
        echo "Low-value processing completed successfully"
        echo "Results saved to: /opt/airflow/logs/low_value_results_{{ ds }}.txt"
        echo "Low value processing completed at $(date)" > /opt/airflow/logs/low_value_results_{{ ds }}.txt
        ''',
    )

    # Generate comprehensive report
    def generate_comprehensive_report(**context):
        """Generate a comprehensive report with all processing results"""
        import socket
        
        current_container = socket.gethostname()
        execution_date = context['ds']
        
        # Get data from database
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Get statistics
        stats = hook.get_first("""
            SELECT 
                COUNT(*) as total_records,
                AVG(data_value) as avg_value,
                MAX(data_value) as max_value,
                MIN(data_value) as min_value,
                COUNT(DISTINCT container_id) as unique_containers
            FROM docker_demo_data 
            WHERE DATE(created_at) = %s
        """, parameters=(execution_date,))
        
        # Get category breakdown
        category_stats = hook.get_records("""
            SELECT category, COUNT(*), AVG(data_value)
            FROM docker_demo_data 
            WHERE DATE(created_at) = %s
            GROUP BY category
            ORDER BY category
        """, parameters=(execution_date,))
        
        # Create comprehensive report
        report = {
            'execution_date': execution_date,
            'report_generated_by_container': current_container,
            'report_timestamp': datetime.now().isoformat(),
            'statistics': {
                'total_records': stats[0] if stats else 0,
                'average_value': float(stats[1]) if stats and stats[1] else 0,
                'max_value': stats[2] if stats else 0,
                'min_value': stats[3] if stats else 0,
                'unique_containers': stats[4] if stats else 0
            },
            'category_breakdown': [
                {
                    'category': cat[0],
                    'count': cat[1],
                    'average_value': float(cat[2])
                } for cat in category_stats
            ]
        }
        
        # Save report to file
        report_path = f"/opt/airflow/logs/comprehensive_report_{execution_date}.json"
        with open(report_path, 'w') as f:
            json.dump(report, f, indent=2)
        
        print("=== Comprehensive Report Generated ===")
        print(f"Report saved to: {report_path}")
        print(f"Total records processed: {report['statistics']['total_records']}")
        print(f"Average value: {report['statistics']['average_value']:.2f}")
        print(f"Categories processed: {len(report['category_breakdown'])}")
        
        return report

    generate_report_task = PythonOperator(
        task_id='generate_comprehensive_report',
        python_callable=generate_comprehensive_report,
    )

    # Join task (runs after branches merge)
    join_branches = DummyOperator(
        task_id='join_processing_branches',
        trigger_rule='none_failed_min_one_success',  # Run if at least one upstream task succeeds
    )

    # Cleanup task
    cleanup_demo_table = PostgresOperator(
        task_id='cleanup_demo_table',
        postgres_conn_id='postgres_default',
        sql='DROP TABLE IF EXISTS docker_demo_data;',
    )

    # Final summary with templating
    final_summary = BashOperator(
        task_id='final_summary',
        bash_command='''
        echo "=== Docker Advanced Concepts DAG Summary ===" > /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "Execution Date: {{ ds }}" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "DAG ID: {{ dag.dag_id }}" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "Task ID: {{ task.task_id }}" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "Container: $HOSTNAME" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "Completion Time: $(date)" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "Pipeline completed successfully!" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "All tasks executed in Docker containers" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "Data processed and stored in PostgreSQL" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "Reports generated and saved to mounted volumes" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        echo "=============================================" >> /opt/airflow/logs/final_summary_{{ ds }}.txt
        
        echo "Final summary generated!"
        cat /opt/airflow/logs/final_summary_{{ ds }}.txt
        ''',
    )

    # Define complex dependencies
    start >> create_demo_table >> generate_data_task >> insert_data_task >> branch_task
    branch_task >> [high_value_processing, low_value_processing]
    [high_value_processing, low_value_processing] >> join_branches
    join_branches >> generate_report_task >> cleanup_demo_table >> final_summary
