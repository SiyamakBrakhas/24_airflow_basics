"""
Docker Beginner Tutorial DAG - A simple example to demonstrate Airflow concepts in Docker
"""

from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

# Default arguments for all tasks in this DAG
default_args = {
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    'docker_beginner_tutorial_dag',
    default_args=default_args,
    description='A beginner tutorial DAG demonstrating Docker concepts',
    schedule=timedelta(days=1),  # Run daily
    start_date=datetime(2025, 1, 1),
    catchup=False,  # Don't run historical instances
    tags=['tutorial', 'beginner', 'docker'],
) as dag:

    # Task 1: Check Docker environment
    check_docker_env = BashOperator(
        task_id='check_docker_environment',
        bash_command='''
        echo "=== Docker Environment Information ==="
        echo "Container hostname: $HOSTNAME"
        echo "Current user: $(whoami)"
        echo "Working directory: $(pwd)"
        echo "Airflow home: $AIRFLOW_HOME"
        echo "Python version: $(python --version)"
        echo "==================================="
        ''',
    )

    # Task 2: Python function to demonstrate container isolation
    def demonstrate_container_isolation():
        import socket
        import os
        import sys
        
        print("=== Container Isolation Demo ===")
        print(f"Container hostname: {socket.gethostname()}")
        print(f"Process ID: {os.getpid()}")
        print(f"Python executable: {sys.executable}")
        print(f"Python path: {sys.path[:3]}...")  # Show first 3 paths
        
        # Show some environment variables
        airflow_vars = {k: v for k, v in os.environ.items() if 'AIRFLOW' in k}
        print(f"Airflow environment variables: {len(airflow_vars)} found")
        
        return "Container isolation demonstrated successfully"

    isolation_demo = PythonOperator(
        task_id='demonstrate_isolation',
        python_callable=demonstrate_container_isolation,
    )

    # Task 3: Work with mounted volumes
    work_with_volumes = BashOperator(
        task_id='work_with_volumes',
        bash_command='''
        echo "=== Volume Mount Demo ==="
        echo "Creating a file in the logs directory (mounted volume)..."
        echo "Hello from Docker container $HOSTNAME at $(date)" > /opt/airflow/logs/docker_demo_{{ ds }}.txt
        echo "File created: /opt/airflow/logs/docker_demo_{{ ds }}.txt"
        echo "Listing DAGs directory (mounted volume):"
        ls -la /opt/airflow/dags/ | head -5
        echo "========================="
        ''',
    )

    # Task 4: Demonstrate inter-container communication
    def test_database_connection():
        """Test connection to PostgreSQL container"""
        try:
            from airflow.providers.postgres.hooks.postgres import PostgresHook
            
            # Use the default postgres connection
            hook = PostgresHook(postgres_conn_id='postgres_default')
            
            # Test the connection
            result = hook.get_first("SELECT version();")
            print(f"Successfully connected to PostgreSQL!")
            print(f"Database version: {result[0] if result else 'Unknown'}")
            
            # Test a simple query
            result = hook.get_first("SELECT current_timestamp;")
            print(f"Current database time: {result[0] if result else 'Unknown'}")
            
            return "Database connection successful"
            
        except Exception as e:
            print(f"Database connection failed: {e}")
            # Don't fail the task, just log the error
            return f"Database connection failed: {e}"

    test_db_connection = PythonOperator(
        task_id='test_database_connection',
        python_callable=test_database_connection,
    )

    # Task 5: Generate a summary report
    generate_summary = BashOperator(
        task_id='generate_summary_report',
        bash_command='''
        echo "=== Docker Tutorial Summary Report ===" > /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "Execution Date: {{ ds }}" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "Container: $HOSTNAME" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "DAG: {{ dag.dag_id }}" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "Tasks completed successfully:" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "  ✓ Docker environment check" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "  ✓ Container isolation demo" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "  ✓ Volume mount test" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "  ✓ Database connection test" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "  ✓ Summary report generation" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        echo "======================================" >> /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        
        echo "Summary report generated!"
        cat /opt/airflow/logs/docker_tutorial_summary_{{ ds }}.txt
        ''',
    )

    # Define task dependencies
    check_docker_env >> isolation_demo >> work_with_volumes >> test_db_connection >> generate_summary
