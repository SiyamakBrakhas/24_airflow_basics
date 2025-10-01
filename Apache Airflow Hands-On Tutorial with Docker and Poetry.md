# Apache Airflow Hands-On Tutorial with Docker and Poetry

This tutorial provides step-by-step exercises to help you practice and reinforce your understanding of Apache Airflow concepts using a modern Docker and Poetry-based development environment. Each exercise builds upon the previous one, gradually introducing more complex features.


## Prerequisites

- Completed the main Airflow beginner's guide
- Docker and Docker Compose installed
- Poetry installed
- Local Airflow environment set up using the setup script
- Basic understanding of Python and command line

## Getting Started with Docker Commands

Before diving into the exercises, let's familiarize ourselves with the essential Docker commands for managing your Airflow environment.

### Basic Docker Compose Commands

```bash
# Start all Airflow services in the background
docker-compose up -d

# Stop all services
docker-compose down

# View logs from all services
docker-compose logs

# View logs from a specific service
docker-compose logs airflow-webserver

# Follow logs in real-time
docker-compose logs -f airflow-scheduler

# Restart a specific service
docker-compose restart airflow-webserver

# Execute commands inside a running container
docker-compose exec airflow-webserver bash

# Check status of all services
docker-compose ps
```

### Managing Dependencies with Poetry

```bash
# Add a new dependency to your project
poetry add pandas

# Add a development dependency
poetry add --group dev pytest

# Install all dependencies
poetry install

# Update dependencies
poetry update

# Show installed packages
poetry show

# Rebuild Docker images after adding dependencies
docker-compose build
```

## Exercise 1: Creating Your First Docker-Based DAG

### Objective
Create a basic DAG that demonstrates task dependencies and different operator types in your Dockerized environment.

### Instructions

1. **Ensure your Airflow environment is running:**
   ```bash
   docker-compose up -d
   ```

2. **Create a new DAG file** `exercise_1_docker_dag.py` in your `dags` directory:

```python
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'exercise_1_docker_dag',
    default_args=default_args,
    description='Exercise 1: Docker-based DAG with basic operators',
    schedule=timedelta(minutes=30),
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['exercise', 'docker', 'beginner'],
) as dag:

    # Task 1: Check Docker environment
    check_environment = BashOperator(
        task_id='check_environment',
        bash_command='echo "Running in Docker container: $HOSTNAME" && whoami && pwd',
    )

    # Task 2: Python function to demonstrate container isolation
    def check_python_environment():
        import sys
        import os
        print(f"Python version: {sys.version}")
        print(f"Current working directory: {os.getcwd()}")
        print(f"Environment variables:")
        for key, value in os.environ.items():
            if 'AIRFLOW' in key:
                print(f"  {key}: {value}")

    python_env_task = PythonOperator(
        task_id='check_python_environment',
        python_callable=check_python_environment,
    )

    # Task 3: List mounted volumes
    list_volumes = BashOperator(
        task_id='list_volumes',
        bash_command='ls -la /opt/airflow/dags && echo "--- Logs ---" && ls -la /opt/airflow/logs',
    )

    # Task 4: Test container networking
    test_network = BashOperator(
        task_id='test_network',
        bash_command='ping -c 3 postgres || echo "Network test completed"',
    )

    # Set dependencies
    check_environment >> python_env_task >> list_volumes >> test_network
```

3. **Monitor the DAG:**
   - Go to `http://localhost:8080`
   - Enable the DAG
   - Trigger a manual run
   - Watch the logs to see how tasks execute inside Docker containers

### Learning Points
- DAGs run inside isolated Docker containers
- File changes on your host machine are reflected in containers via volume mounts
- Containers can communicate with each other (like the postgres database)

## Exercise 2: Working with XComs in Docker Environment

### Objective
Learn how to pass data between tasks using XComs in a containerized environment.

### Instructions

1. **Create** `exercise_2_docker_xcom_dag.py`:

```python
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
import json
import random

default_args = {
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'exercise_2_docker_xcom_dag',
    default_args=default_args,
    description='Exercise 2: XCom data passing in Docker',
    schedule='0 9 * * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['exercise', 'docker', 'xcom'],
) as dag:

    def generate_container_data():
        """Generate data with container information"""
        import socket
        import os
        
        data = {
            'container_hostname': socket.gethostname(),
            'container_id': os.environ.get('HOSTNAME', 'unknown'),
            'random_number': random.randint(1, 100),
            'timestamp': datetime.now().isoformat(),
            'airflow_version': os.environ.get('AIRFLOW_VERSION', 'unknown')
        }
        print(f"Generated data in container {data['container_hostname']}: {data}")
        return data

    generate_task = PythonOperator(
        task_id='generate_container_data',
        python_callable=generate_container_data,
    )

    def process_container_data(**context):
        """Process data from another container"""
        import socket
        
        # Pull data from the previous task
        data = context['task_instance'].xcom_pull(task_ids='generate_container_data')
        current_container = socket.gethostname()
        
        print(f"Processing in container {current_container}")
        print(f"Received data from container {data['container_hostname']}")
        print(f"Data: {data}")
        
        # Process the data
        processed_data = {
            'original_container': data['container_hostname'],
            'processing_container': current_container,
            'doubled_number': data['random_number'] * 2,
            'processed_at': datetime.now().isoformat()
        }
        
        return processed_data

    process_task = PythonOperator(
        task_id='process_container_data',
        python_callable=process_container_data,
    )

    # Save results to a file that persists via volume mount
    save_results = BashOperator(
        task_id='save_results',
        bash_command='''
        echo "Saving results to mounted volume..."
        mkdir -p /opt/airflow/logs/exercise_results
        echo "{{ ti.xcom_pull(task_ids='process_container_data') }}" > /opt/airflow/logs/exercise_results/xcom_results_{{ ds }}.json
        echo "Results saved to: /opt/airflow/logs/exercise_results/xcom_results_{{ ds }}.json"
        ''',
    )

    generate_task >> process_task >> save_results
```

2. **Test the XCom functionality:**
   - Enable and run the DAG
   - Check the logs to see how data flows between different containers
   - Look for the saved results file in your local `logs/exercise_results/` directory

## Exercise 3: Adding New Dependencies with Poetry

### Objective
Learn how to add new Python packages to your Airflow environment using Poetry and Docker.

### Instructions

1. **Add pandas to your project:**
   ```bash
   poetry add pandas
   ```

2. **Rebuild your Docker images:**
   ```bash
   docker-compose build
   docker-compose up -d
   ```

3. **Create** `exercise_3_docker_pandas_dag.py`:

```python
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
import pandas as pd
import json

default_args = {
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'exercise_3_docker_pandas_dag',
    default_args=default_args,
    description='Exercise 3: Using pandas in Docker environment',
    schedule=timedelta(hours=2),
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['exercise', 'docker', 'pandas'],
) as dag:

    def create_sample_data():
        """Create sample data using pandas"""
        import random
        
        # Create sample dataset
        data = {
            'id': range(1, 101),
            'value': [random.randint(1, 1000) for _ in range(100)],
            'category': [random.choice(['A', 'B', 'C']) for _ in range(100)],
            'timestamp': [datetime.now().isoformat() for _ in range(100)]
        }
        
        df = pd.DataFrame(data)
        print(f"Created DataFrame with shape: {df.shape}")
        print(f"Sample data:\n{df.head()}")
        
        # Save to mounted volume
        df.to_csv('/opt/airflow/logs/sample_data.csv', index=False)
        
        # Return summary statistics
        summary = {
            'total_rows': len(df),
            'mean_value': df['value'].mean(),
            'max_value': df['value'].max(),
            'min_value': df['value'].min(),
            'categories': df['category'].value_counts().to_dict()
        }
        
        return summary

    create_data_task = PythonOperator(
        task_id='create_sample_data',
        python_callable=create_sample_data,
    )

    def analyze_data(**context):
        """Analyze the created data"""
        # Pull summary from previous task
        summary = context['task_instance'].xcom_pull(task_ids='create_sample_data')
        
        # Read the CSV file
        df = pd.read_csv('/opt/airflow/logs/sample_data.csv')
        
        print(f"Loaded DataFrame with {len(df)} rows")
        print(f"Summary statistics: {summary}")
        
        # Perform analysis
        analysis = {
            'summary_stats': summary,
            'category_analysis': df.groupby('category')['value'].agg(['mean', 'std', 'count']).to_dict(),
            'high_value_count': len(df[df['value'] > 500]),
            'analysis_timestamp': datetime.now().isoformat()
        }
        
        # Save analysis results
        with open('/opt/airflow/logs/analysis_results.json', 'w') as f:
            json.dump(analysis, f, indent=2)
        
        return analysis

    analyze_data_task = PythonOperator(
        task_id='analyze_data',
        python_callable=analyze_data,
    )

    create_data_task >> analyze_data_task
```

4. **Verify the new dependency works:**
   - Run the DAG and check that pandas operations execute successfully
   - Look for the generated CSV and JSON files in your local `logs` directory

## Exercise 4: Database Connectivity in Docker

### Objective
Learn how to connect to the PostgreSQL database from your DAG tasks.

### Instructions

1. **Add the PostgreSQL provider to your dependencies:**
   ```bash
   poetry add apache-airflow-providers-postgres
   docker-compose build
   docker-compose up -d
   ```

2. **Create** `exercise_4_docker_database_dag.py`:

```python
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd

default_args = {
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'exercise_4_docker_database_dag',
    default_args=default_args,
    description='Exercise 4: Database operations in Docker',
    schedule=None,  # Manual trigger
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['exercise', 'docker', 'database'],
) as dag:

    # Create a table
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres_default',
        sql='''
        CREATE TABLE IF NOT EXISTS exercise_data (
            id SERIAL PRIMARY KEY,
            name VARCHAR(100),
            value INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        ''',
    )

    def insert_sample_data():
        """Insert sample data using PostgresHook"""
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Sample data
        data = [
            ('Alice', 100),
            ('Bob', 200),
            ('Charlie', 300),
            ('Diana', 400),
            ('Eve', 500)
        ]
        
        # Insert data
        for name, value in data:
            hook.run(
                "INSERT INTO exercise_data (name, value) VALUES (%s, %s)",
                parameters=(name, value)
            )
        
        print(f"Inserted {len(data)} records")

    insert_data_task = PythonOperator(
        task_id='insert_sample_data',
        python_callable=insert_sample_data,
    )

    def query_and_analyze():
        """Query data and perform analysis"""
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Query data
        df = hook.get_pandas_df("SELECT * FROM exercise_data ORDER BY created_at DESC")
        
        print(f"Retrieved {len(df)} records")
        print(df.head())
        
        # Perform analysis
        analysis = {
            'total_records': len(df),
            'average_value': df['value'].mean(),
            'max_value': df['value'].max(),
            'min_value': df['value'].min(),
            'latest_entry': df.iloc[0]['name'] if len(df) > 0 else None
        }
        
        print(f"Analysis: {analysis}")
        return analysis

    query_task = PythonOperator(
        task_id='query_and_analyze',
        python_callable=query_and_analyze,
    )

    # Clean up
    cleanup_table = PostgresOperator(
        task_id='cleanup_table',
        postgres_conn_id='postgres_default',
        sql='DROP TABLE IF EXISTS exercise_data;',
    )

    create_table >> insert_data_task >> query_task >> cleanup_table
```

3. **Set up the database connection:**
   - Go to Admin → Connections in the Airflow UI
   - Edit the `postgres_default` connection:
     - Host: `postgres`
     - Schema: `airflow`
     - Login: `airflow`
     - Password: `airflow`
     - Port: `5432`

## Exercise 5: Real-World ETL Pipeline with Docker

### Objective
Build a complete ETL pipeline that demonstrates the power of containerized Airflow.

### Instructions

1. **Add additional dependencies:**
   ```bash
   poetry add requests beautifulsoup4
   docker-compose build
   docker-compose up -d
   ```

2. **Create** `exercise_5_docker_etl_dag.py`:

```python
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
import pandas as pd
import requests
import json
import os

default_args = {
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'exercise_5_docker_etl_dag',
    default_args=default_args,
    description='Exercise 5: Complete ETL pipeline in Docker',
    schedule='0 6 * * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['exercise', 'docker', 'etl', 'pipeline'],
) as dag:

    def extract_data(**context):
        """Extract data from a public API"""
        # Using JSONPlaceholder API for demo
        url = "https://jsonplaceholder.typicode.com/posts"
        
        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            print(f"Extracted {len(data)} records from API")
            
            # Save raw data
            raw_data_path = f"/opt/airflow/logs/raw_data_{context['ds']}.json"
            with open(raw_data_path, 'w') as f:
                json.dump(data, f, indent=2)
            
            return {
                'records_count': len(data),
                'file_path': raw_data_path,
                'extraction_time': datetime.now().isoformat()
            }
            
        except Exception as e:
            print(f"Error extracting data: {e}")
            raise

    extract_task = PythonOperator(
        task_id='extract_data',
        python_callable=extract_data,
    )

    def transform_data(**context):
        """Transform the extracted data"""
        # Get extraction info
        extract_info = context['task_instance'].xcom_pull(task_ids='extract_data')
        
        # Load raw data
        with open(extract_info['file_path'], 'r') as f:
            raw_data = json.load(f)
        
        # Transform to DataFrame
        df = pd.DataFrame(raw_data)
        
        # Data transformations
        df['title_length'] = df['title'].str.len()
        df['body_length'] = df['body'].str.len()
        df['word_count'] = df['body'].str.split().str.len()
        df['processed_at'] = datetime.now().isoformat()
        
        # Filter and clean
        df_clean = df[df['title_length'] > 10].copy()  # Filter short titles
        df_clean['title'] = df_clean['title'].str.title()  # Title case
        
        # Save transformed data
        transformed_path = f"/opt/airflow/logs/transformed_data_{context['ds']}.csv"
        df_clean.to_csv(transformed_path, index=False)
        
        print(f"Transformed {len(df_clean)} records (filtered from {len(df)})")
        
        return {
            'original_count': len(df),
            'transformed_count': len(df_clean),
            'file_path': transformed_path,
            'avg_title_length': df_clean['title_length'].mean(),
            'avg_word_count': df_clean['word_count'].mean()
        }

    transform_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data,
    )

    def load_and_analyze(**context):
        """Load data and generate analysis report"""
        # Get transformation info
        transform_info = context['task_instance'].xcom_pull(task_ids='transform_data')
        
        # Load transformed data
        df = pd.read_csv(transform_info['file_path'])
        
        # Generate analysis
        analysis = {
            'pipeline_date': context['ds'],
            'total_records': len(df),
            'statistics': {
                'avg_title_length': df['title_length'].mean(),
                'avg_body_length': df['body_length'].mean(),
                'avg_word_count': df['word_count'].mean(),
                'max_word_count': df['word_count'].max(),
                'min_word_count': df['word_count'].min()
            },
            'top_authors': df['userId'].value_counts().head().to_dict(),
            'processing_summary': {
                'extracted': transform_info['original_count'],
                'transformed': transform_info['transformed_count'],
                'success_rate': (transform_info['transformed_count'] / transform_info['original_count']) * 100
            },
            'generated_at': datetime.now().isoformat()
        }
        
        # Save analysis report
        report_path = f"/opt/airflow/logs/analysis_report_{context['ds']}.json"
        with open(report_path, 'w') as f:
            json.dump(analysis, f, indent=2)
        
        print("=== ETL PIPELINE ANALYSIS REPORT ===")
        print(f"Date: {analysis['pipeline_date']}")
        print(f"Records processed: {analysis['total_records']}")
        print(f"Success rate: {analysis['processing_summary']['success_rate']:.2f}%")
        print(f"Average word count: {analysis['statistics']['avg_word_count']:.2f}")
        
        return analysis

    load_task = PythonOperator(
        task_id='load_and_analyze',
        python_callable=load_and_analyze,
    )

    # Generate summary report
    generate_report = BashOperator(
        task_id='generate_summary_report',
        bash_command='''
        echo "=== ETL PIPELINE SUMMARY ===" > /opt/airflow/logs/pipeline_summary_{{ ds }}.txt
        echo "Date: {{ ds }}" >> /opt/airflow/logs/pipeline_summary_{{ ds }}.txt
        echo "Container: $HOSTNAME" >> /opt/airflow/logs/pipeline_summary_{{ ds }}.txt
        echo "Files generated:" >> /opt/airflow/logs/pipeline_summary_{{ ds }}.txt
        ls -la /opt/airflow/logs/*{{ ds }}* >> /opt/airflow/logs/pipeline_summary_{{ ds }}.txt
        echo "Pipeline completed successfully!" >> /opt/airflow/logs/pipeline_summary_{{ ds }}.txt
        cat /opt/airflow/logs/pipeline_summary_{{ ds }}.txt
        ''',
    )

    # Cleanup old files (keep last 7 days)
    cleanup_old_files = BashOperator(
        task_id='cleanup_old_files',
        bash_command='''
        echo "Cleaning up files older than 7 days..."
        find /opt/airflow/logs -name "raw_data_*.json" -mtime +7 -delete
        find /opt/airflow/logs -name "transformed_data_*.csv" -mtime +7 -delete
        find /opt/airflow/logs -name "analysis_report_*.json" -mtime +7 -delete
        echo "Cleanup completed"
        ''',
    )

    # Define pipeline
    extract_task >> transform_task >> load_task >> generate_report >> cleanup_old_files
```

3. **Run the complete pipeline:**
   - Enable the DAG
   - Trigger a manual run
   - Monitor the execution and check the generated files in your `logs` directory

## Docker Environment Management

### Useful Commands for Development

```bash
# View container resource usage
docker stats

# Access a specific container
docker-compose exec airflow-webserver bash
docker-compose exec airflow-scheduler bash
docker-compose exec postgres psql -U airflow -d airflow

# View container logs
docker-compose logs -f airflow-webserver
docker-compose logs -f airflow-scheduler

# Restart specific services
docker-compose restart airflow-webserver
docker-compose restart airflow-scheduler

# Update and rebuild after dependency changes
poetry add new-package
docker-compose build
docker-compose up -d

# Clean up Docker resources
docker system prune
docker volume prune
```

### Troubleshooting Common Issues

1. **DAG not appearing**: Check for Python syntax errors and container logs
2. **Import errors**: Ensure dependencies are added to `pyproject.toml` and containers are rebuilt
3. **Permission issues**: Check the `AIRFLOW_UID` in your `.env` file
4. **Database connection issues**: Verify the `postgres_default` connection settings
5. **Container startup issues**: Check Docker logs and ensure sufficient system resources

## Next Steps

After completing these exercises, you should have a solid understanding of:

- Running Airflow in a containerized environment
- Managing dependencies with Poetry
- Passing data between containers using XComs
- Connecting to databases from containerized tasks
- Building complete ETL pipelines with Docker

Consider exploring:
- **Custom Docker images**: Create specialized images for specific use cases
- **Kubernetes deployment**: Scale your Airflow setup using Kubernetes
- **CI/CD integration**: Automate testing and deployment of your DAGs
- **Monitoring and alerting**: Set up comprehensive monitoring for your pipelines
