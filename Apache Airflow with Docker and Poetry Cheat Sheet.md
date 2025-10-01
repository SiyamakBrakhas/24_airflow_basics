# Apache Airflow with Docker and Poetry Cheat Sheet

Quick reference guide for common Airflow, Docker, and Poetry commands, concepts, and code patterns for modern containerized development.

## Quick Setup

### Initial Project Setup
```bash
# Clone or create project directory
mkdir my-airflow-project && cd my-airflow-project

# Run the setup script
./setup-docker-airflow.sh

# Access Airflow UI
# URL: http://localhost:8080
# Username: admin
# Password: admin123
```

## Docker Commands

### Docker Compose Management
```bash
# Start all services in background
docker-compose up -d

# Stop all services
docker-compose down

# Stop and remove volumes (⚠️ deletes data)
docker-compose down -v

# View status of all services
docker-compose ps

# Restart specific service
docker-compose restart airflow-webserver
docker-compose restart airflow-scheduler

# View logs
docker-compose logs                    # All services
docker-compose logs airflow-webserver  # Specific service
docker-compose logs -f airflow-scheduler  # Follow logs

# Build/rebuild images
docker-compose build
docker-compose build --no-cache  # Force rebuild

# Scale services
docker-compose up -d --scale airflow-worker=3
```

### Container Interaction
```bash
# Execute commands in running containers
docker-compose exec airflow-webserver bash
docker-compose exec airflow-scheduler bash
docker-compose exec postgres psql -U airflow -d airflow

# Run one-off commands
docker-compose run --rm airflow-webserver airflow dags list
docker-compose run --rm airflow-webserver python -c "import pandas; print('OK')"

# Copy files to/from containers
docker cp local-file.txt container-name:/opt/airflow/
docker cp container-name:/opt/airflow/logs/file.txt ./
```

### Docker System Management
```bash
# View resource usage
docker stats

# Clean up unused resources
docker system prune              # Remove unused containers, networks, images
docker system prune -a           # Remove all unused images
docker volume prune              # Remove unused volumes
docker image prune               # Remove dangling images

# View disk usage
docker system df
```

## Poetry Commands

### Dependency Management
```bash
# Add new dependency
poetry add pandas
poetry add requests beautifulsoup4
poetry add "apache-airflow-providers-postgres>=5.0.0"

# Add development dependencies
poetry add --group dev pytest black flake8
poetry add --group dev jupyter ipykernel

# Remove dependency
poetry remove pandas

# Update dependencies
poetry update                    # Update all
poetry update pandas            # Update specific package

# Show installed packages
poetry show                     # List all
poetry show pandas             # Show specific package details
poetry show --tree             # Show dependency tree
```

### Environment Management
```bash
# Install all dependencies
poetry install

# Install without dev dependencies
poetry install --no-dev

# Install specific groups
poetry install --with dev
poetry install --only dev

# Export requirements
poetry export -f requirements.txt --output requirements.txt
poetry export --dev -f requirements.txt --output requirements-dev.txt
```

### After Adding Dependencies
```bash
# Rebuild Docker images with new dependencies
docker-compose build
docker-compose up -d

# Or rebuild specific service
docker-compose build airflow-webserver
docker-compose up -d airflow-webserver
```

## Airflow CLI Commands (in Docker)

### DAG Management
```bash
# List all DAGs
docker-compose exec airflow-webserver airflow dags list

# Test a DAG
docker-compose exec airflow-webserver airflow dags test my_dag_id 2025-01-01

# Trigger a DAG
docker-compose exec airflow-webserver airflow dags trigger my_dag_id

# Pause/unpause DAG
docker-compose exec airflow-webserver airflow dags pause my_dag_id
docker-compose exec airflow-webserver airflow dags unpause my_dag_id
```

### Task Management
```bash
# Test a specific task
docker-compose exec airflow-webserver airflow tasks test my_dag_id my_task_id 2025-01-01

# View task logs
docker-compose exec airflow-webserver airflow tasks logs my_dag_id my_task_id 2025-01-01

# List tasks in a DAG
docker-compose exec airflow-webserver airflow tasks list my_dag_id
```

### Database Operations
```bash
# Initialize database
docker-compose exec airflow-webserver airflow db init

# Upgrade database
docker-compose exec airflow-webserver airflow db upgrade

# Reset database (⚠️ deletes all data)
docker-compose exec airflow-webserver airflow db reset
```

## Basic DAG Structure

### Simple DAG Template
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
    'my_dag_id',
    default_args=default_args,
    description='My DAG description',
    schedule=timedelta(days=1),  # or '0 0 * * *' for cron
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['tag1', 'tag2'],
) as dag:
    
    # Your tasks here
    pass
```

### Docker-Aware Task Examples
```python
# Check container environment
check_env = BashOperator(
    task_id='check_environment',
    bash_command='echo "Container: $HOSTNAME" && whoami && pwd',
)

# Use mounted volumes
save_data = BashOperator(
    task_id='save_data',
    bash_command='echo "{{ ds }}" > /opt/airflow/logs/execution_date.txt',
)

# Python task with container info
def get_container_info():
    import socket
    import os
    print(f"Container hostname: {socket.gethostname()}")
    print(f"Airflow home: {os.environ.get('AIRFLOW_HOME')}")

container_info_task = PythonOperator(
    task_id='container_info',
    python_callable=get_container_info,
)
```

## Common Operators

### BashOperator
```python
bash_task = BashOperator(
    task_id='my_bash_task',
    bash_command='echo "Hello from container $HOSTNAME"',
)

# With templating
templated_bash = BashOperator(
    task_id='templated_bash',
    bash_command='echo "Execution date: {{ ds }}" > /opt/airflow/logs/{{ ds }}.txt',
)
```

### PythonOperator
```python
def my_function():
    print("Hello from Python in Docker!")
    return "success"

python_task = PythonOperator(
    task_id='my_python_task',
    python_callable=my_function,
)

# With parameters
def process_data(name, value):
    print(f"Processing {name} with value {value}")

python_task_with_params = PythonOperator(
    task_id='process_data',
    python_callable=process_data,
    op_kwargs={'name': 'test', 'value': 42},
)
```

### PostgresOperator (Database in Docker)
```python
from airflow.providers.postgres.operators.postgres import PostgresOperator

create_table = PostgresOperator(
    task_id='create_table',
    postgres_conn_id='postgres_default',  # Uses Docker postgres service
    sql='''
    CREATE TABLE IF NOT EXISTS my_table (
        id SERIAL PRIMARY KEY,
        name VARCHAR(100),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    ''',
)
```

## XCom (Cross-Communication)

### Push and Pull Data
```python
def push_data():
    return {"key": "value", "number": 42}

def pull_data(**context):
    data = context['task_instance'].xcom_pull(task_ids='push_task')
    print(f"Received: {data}")

push_task = PythonOperator(task_id='push_task', python_callable=push_data)
pull_task = PythonOperator(task_id='pull_task', python_callable=pull_data)

push_task >> pull_task
```

## File Operations in Docker

### Working with Mounted Volumes
```python
# Save to logs directory (mounted volume)
save_file = BashOperator(
    task_id='save_file',
    bash_command='echo "Data from {{ ds }}" > /opt/airflow/logs/output_{{ ds }}.txt',
)

# Python file operations
def save_python_data(**context):
    import json
    data = {"execution_date": context['ds'], "task_id": context['task'].task_id}
    with open(f"/opt/airflow/logs/python_data_{context['ds']}.json", 'w') as f:
        json.dump(data, f)

save_python_task = PythonOperator(
    task_id='save_python_data',
    python_callable=save_python_data,
)
```

## Database Connections

### Default Connections in Docker Setup
- **postgres_default**: PostgreSQL database
  - Host: `postgres`
  - Database: `airflow`
  - Username: `airflow`
  - Password: `airflow`
  - Port: `5432`

### Using Database Hooks
```python
from airflow.providers.postgres.hooks.postgres import PostgresHook

def query_database():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Execute query and get results
    results = hook.get_records("SELECT * FROM my_table LIMIT 10")
    print(f"Query returned {len(results)} rows")
    
    # Get pandas DataFrame
    df = hook.get_pandas_df("SELECT * FROM my_table")
    print(f"DataFrame shape: {df.shape}")

query_task = PythonOperator(
    task_id='query_database',
    python_callable=query_database,
)
```

## Environment Configuration

### Environment Variables (.env file)
```bash
# User permissions
AIRFLOW_UID=50000

# Airflow configuration
AIRFLOW__CORE__LOAD_EXAMPLES=false
AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true
AIRFLOW__WEBSERVER__EXPOSE_CONFIG=true

# Database
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@postgres/airflow

# Additional packages
_PIP_ADDITIONAL_REQUIREMENTS=pandas==2.1.0 requests==2.31.0
```

### Adding Custom Configuration
```python
# In your DAG files, access environment variables
import os

def get_config():
    custom_setting = os.environ.get('MY_CUSTOM_SETTING', 'default_value')
    print(f"Custom setting: {custom_setting}")
```

## Debugging and Troubleshooting

### Common Issues and Solutions

#### DAG Not Appearing
```bash
# Check for syntax errors
docker-compose exec airflow-webserver python /opt/airflow/dags/my_dag.py

# Check scheduler logs
docker-compose logs airflow-scheduler

# Refresh DAGs
docker-compose exec airflow-webserver airflow dags reserialize
```

#### Import Errors
```bash
# Check if package is installed
docker-compose exec airflow-webserver pip list | grep pandas

# Add missing package
poetry add pandas
docker-compose build
docker-compose up -d
```

#### Permission Issues
```bash
# Check file permissions
ls -la dags/

# Fix ownership (Linux/macOS)
sudo chown -R $(id -u):$(id -g) dags/ logs/ plugins/

# Update AIRFLOW_UID in .env file
echo "AIRFLOW_UID=$(id -u)" >> .env
```

#### Database Connection Issues
```bash
# Test database connection
docker-compose exec postgres psql -U airflow -d airflow -c "SELECT 1;"

# Check connection in Airflow
docker-compose exec airflow-webserver airflow connections test postgres_default
```

### Monitoring Commands
```bash
# Check service health
docker-compose ps

# Monitor resource usage
docker stats

# View all logs
docker-compose logs -f

# Check disk usage
docker system df
du -sh logs/ dags/ plugins/
```

## Development Workflow

### Daily Development Cycle
```bash
# 1. Start environment
docker-compose up -d

# 2. Develop DAGs (edit files in dags/ directory)
# Files are automatically synced via volume mounts

# 3. Add new dependencies if needed
poetry add new-package
docker-compose build
docker-compose up -d

# 4. Test DAGs
docker-compose exec airflow-webserver airflow dags test my_dag 2025-01-01

# 5. Stop environment when done
docker-compose down
```

### Production Deployment Preparation
```bash
# Export dependencies
poetry export -f requirements.txt --output requirements.txt

# Build production image
docker build -t my-airflow:latest .

# Test production image
docker run --rm my-airflow:latest airflow version
```

## Useful Aliases

Add these to your shell profile for convenience:

```bash
# Docker Compose shortcuts
alias dcup='docker-compose up -d'
alias dcdown='docker-compose down'
alias dcps='docker-compose ps'
alias dclogs='docker-compose logs -f'
alias dcbuild='docker-compose build'

# Airflow shortcuts
alias af-cli='docker-compose exec airflow-webserver airflow'
alias af-bash='docker-compose exec airflow-webserver bash'
alias af-logs='docker-compose logs -f airflow-scheduler'

# Poetry shortcuts
alias pa='poetry add'
alias pi='poetry install'
alias ps='poetry show'
```

## Best Practices

### Project Structure
```
my-airflow-project/
├── dags/                   # DAG files
├── plugins/               # Custom plugins
├── logs/                  # Airflow logs (mounted volume)
├── config/               # Airflow configuration
├── tests/                # Unit tests
├── docker-compose.yml    # Docker services definition
├── Dockerfile           # Custom Airflow image
├── pyproject.toml       # Poetry dependencies
├── .env                 # Environment variables
├── .gitignore          # Git ignore rules
└── README.md           # Project documentation
```

### Security
- Change default passwords in production
- Use secrets management for sensitive data
- Regularly update base images and dependencies
- Limit container privileges
- Use non-root users in containers

### Performance
- Monitor container resource usage
- Use appropriate executor for your workload
- Optimize DAG design for parallelism
- Clean up old logs and data regularly
- Use connection pooling for databases
