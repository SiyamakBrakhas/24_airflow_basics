# Apache Airflow Learning Project with Docker and Poetry

A comprehensive learning package for Apache Airflow using modern development tools including Docker for containerization and Poetry for dependency management. This project is designed for beginners who want to learn both Airflow and Docker concepts simultaneously.

## 📚 What's Included

This learning package contains:

- **Complete Airflow beginner's guide** with Docker and Poetry integration
- **Docker fundamentals tutorial** for beginners
- **Hands-on exercises** with progressive difficulty
- **Quick reference cheat sheet** for daily development
- **Production-ready setup** using Docker Compose
- **Automated setup script** for easy initialization

## 🚀 Quick Start

### Prerequisites

- **Docker and Docker Compose** - [Installation Guide](https://docs.docker.com/get-docker/)
- **Poetry** - [Installation Guide](https://python-poetry.org/docs/#installation)
- **Git** (optional) - For version control

### One-Command Setup

```bash
# Make the setup script executable and run it
chmod +x setup-docker-airflow.sh
./setup-docker-airflow.sh
```

This script will:
- ✅ Check all prerequisites
- ✅ Create project structure
- ✅ Set up environment configuration
- ✅ Install Python dependencies with Poetry
- ✅ Pull and build Docker images
- ✅ Initialize Airflow database
- ✅ Start all services

### Access Airflow

Once setup is complete:
- **Web UI**: http://localhost:8080
- **Username**: `admin`
- **Password**: `admin123`

## 📖 Learning Materials

### 1. Docker Fundamentals Guide
**File**: `docker_fundamentals_guide.md`

Complete introduction to Docker concepts including:
- What is containerization and why use it
- Core Docker concepts (images, containers, volumes)
- Installation and basic commands
- Docker Compose for multi-container applications
- Best practices and security considerations

### 2. Airflow Beginner's Guide
**File**: `airflow_beginner_guide.md`

Comprehensive Airflow tutorial covering:
- Introduction to workflow orchestration
- Core Airflow concepts (DAGs, operators, tasks)
- Setting up Airflow with Docker and Poetry
- Creating your first DAGs
- Advanced features and best practices

### 3. Hands-On Tutorial
**File**: `airflow_hands_on_tutorial.md`

Progressive exercises including:
- **Exercise 1**: Basic Docker-based DAG creation
- **Exercise 2**: XCom data passing between containers
- **Exercise 3**: Adding dependencies with Poetry
- **Exercise 4**: Database connectivity in Docker
- **Exercise 5**: Complete ETL pipeline

### 4. Quick Reference Cheat Sheet
**File**: `airflow_cheat_sheet.md`

Essential commands and patterns for:
- Docker and Docker Compose operations
- Poetry dependency management
- Airflow CLI commands in containers
- Common DAG patterns and operators
- Troubleshooting and debugging

## 🏗️ Project Structure

```
airflow-learning-project/
├── dags/                          # Your DAG files go here
│   ├── __init__.py
│   ├── beginner_tutorial_dag.py   # Example basic DAG
│   └── advanced_concepts_dag.py   # Example advanced DAG
├── plugins/                       # Custom Airflow plugins
│   └── __init__.py
├── logs/                         # Airflow logs (auto-created)
├── config/                       # Airflow configuration files
├── tests/                        # Unit tests for your DAGs
│   └── __init__.py
├── docker-compose.yml            # Multi-container setup
├── Dockerfile                    # Custom Airflow image
├── pyproject.toml               # Poetry dependencies
├── airflow.env                  # Environment variables template
├── setup-docker-airflow.sh     # Automated setup script
├── .gitignore                   # Git ignore rules
└── README.md                    # This file
```

## 🐳 Docker Services

The Docker Compose setup includes:

| Service | Description | Port |
|---------|-------------|------|
| **airflow-webserver** | Web UI and API | 8080 |
| **airflow-scheduler** | Task scheduling engine | - |
| **airflow-worker** | Task execution (LocalExecutor) | - |
| **airflow-triggerer** | Handles deferred tasks | - |
| **postgres** | Metadata database | 5432 |

## 🔧 Common Commands

### Environment Management
```bash
# Start all services
docker-compose up -d

# Stop all services
docker-compose down

# View service status
docker-compose ps

# View logs
docker-compose logs -f airflow-scheduler
```

### Dependency Management
```bash
# Add new Python package
poetry add pandas

# Rebuild containers with new dependencies
docker-compose build
docker-compose up -d

# View installed packages
poetry show
```

### Airflow Operations
```bash
# List DAGs
docker-compose exec airflow-webserver airflow dags list

# Test a DAG
docker-compose exec airflow-webserver airflow dags test my_dag_id 2025-01-01

# Trigger a DAG
docker-compose exec airflow-webserver airflow dags trigger my_dag_id
```

## 📝 Creating Your First DAG

1. **Create a new Python file** in the `dags/` directory:

```python
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    'my_first_dag',
    description='My first Airflow DAG',
    schedule=timedelta(days=1),
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['tutorial'],
) as dag:

    hello_task = BashOperator(
        task_id='say_hello',
        bash_command='echo "Hello from Airflow in Docker!"',
    )
```

2. **Save the file** and it will automatically appear in the Airflow UI
3. **Enable the DAG** in the web interface
4. **Trigger a manual run** to test it

## 🔍 Troubleshooting

### Common Issues

**DAG not appearing in UI:**
```bash
# Check for Python syntax errors
docker-compose exec airflow-webserver python /opt/airflow/dags/my_dag.py

# Check scheduler logs
docker-compose logs airflow-scheduler
```

**Import errors:**
```bash
# Add missing dependency
poetry add missing-package
docker-compose build
docker-compose up -d
```

**Permission issues:**
```bash
# Check AIRFLOW_UID in .env file
echo "AIRFLOW_UID=$(id -u)" >> .env
docker-compose down
docker-compose up -d
```

### Getting Help

- Check the troubleshooting section in `airflow_cheat_sheet.md`
- Review container logs: `docker-compose logs [service-name]`
- Access container shell: `docker-compose exec airflow-webserver bash`

## 🎯 Learning Path

### Beginner (Week 1-2)
1. Read `docker_fundamentals_guide.md`
2. Complete the setup process
3. Read `airflow_beginner_guide.md`
4. Complete Exercises 1-2 from the hands-on tutorial

### Intermediate (Week 3-4)
1. Complete Exercises 3-4 from the hands-on tutorial
2. Create your own custom DAGs
3. Experiment with different operators
4. Learn about XComs and task dependencies

### Advanced (Week 5+)
1. Complete Exercise 5 (ETL pipeline)
2. Explore custom operators and hooks
3. Set up monitoring and alerting
4. Learn about production deployment strategies

## 🚀 Next Steps

After mastering the basics:

- **Production Deployment**: Learn about Kubernetes, Helm charts, and cloud deployments
- **Advanced Features**: Explore sensors, SubDAGs, and the TaskFlow API
- **Monitoring**: Set up comprehensive logging, metrics, and alerting
- **CI/CD**: Implement automated testing and deployment pipelines
- **Custom Development**: Create custom operators, hooks, and plugins

## 📚 Additional Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Docker Documentation](https://docs.docker.com/)
- [Poetry Documentation](https://python-poetry.org/docs/)
- [Airflow Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

## 🤝 Contributing

This is a learning project, but improvements are welcome! Consider:
- Adding more example DAGs
- Improving documentation
- Adding more exercises
- Sharing your learning experience

## 📄 License

This project is provided for educational purposes. Apache Airflow is licensed under the Apache License 2.0.

---

**Happy Learning!** 🎉

Start your journey with `./setup-docker-airflow.sh` and explore the world of workflow orchestration with Apache Airflow!
