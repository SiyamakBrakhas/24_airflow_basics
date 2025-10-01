# A Beginner's Guide to Apache Airflow with Docker and Poetry

Welcome to your comprehensive guide to learning Apache Airflow! This guide is designed for complete beginners and will walk you through the fundamental concepts, installation, and practical application of Airflow for orchestrating your workflows using modern tools like Docker and Poetry.

## Table of Contents

1.  [Introduction to Apache Airflow](#introduction-to-apache-airflow)
2.  [Core Airflow Concepts](#core-airflow-concepts)
3.  [Introduction to Docker and Poetry](#introduction-to-docker-and-poetry)
4.  [Setting Up Your Local Airflow Environment](#setting-up-your-local-airflow-environment)
5.  [Understanding the Dockerized Setup](#understanding-the-dockerized-setup)
6.  [Your First Airflow DAG](#your-first-airflow-dag)
7.  [Exploring Advanced Concepts](#exploring-advanced-concepts)
8.  [Conclusion and Next Steps](#conclusion-and-next-steps)
9.  [References](#references)

## Introduction to Apache Airflow

Apache Airflow is a powerful open-source platform designed to programmatically author, schedule, and monitor workflows. Originally created by Airbnb in 2014, it has become a top-level Apache project and a de facto standard for workflow orchestration in the data engineering community. Airflow allows you to define your workflows as code, providing a dynamic, extensible, and scalable way to manage complex data pipelines.

> **What is a workflow?** A workflow is a sequence of tasks that are executed in a specific order. In the context of data processing, this could involve extracting data from a source, transforming it, and loading it into a destination (ETL/ELT), training a machine learning model, or generating a report.

Airflow is not a data processing engine itself, but rather a tool for orchestrating and managing the execution of tasks across various systems. It provides a rich web-based user interface to visualize your pipelines, monitor their progress, and troubleshoot issues.

### Why Choose Airflow?

- **Workflows as Code:** Defining your pipelines in Python allows for version control, collaboration, and the creation of dynamic, flexible workflows.
- **Extensibility:** A vast ecosystem of pre-built *operators* allows you to connect to a wide range of external systems, and you can easily create your own custom operators.
- **Scalability:** Airflow can be scaled from a single-machine setup to a distributed architecture capable of handling a massive number of workflows.
- **Rich Scheduling:** Airflow provides a powerful scheduling system that supports both time-based and trigger-based workflows.
- **Vibrant Community:** As an open-source project, Airflow benefits from a large and active community that contributes to its development and provides support.

## Core Airflow Concepts

| Component | Description |
| :--- | :--- |
| **DAG (Directed Acyclic Graph)** | A collection of all the tasks you want to run, organized in a way that reflects their relationships and dependencies. |
| **Operator** | A pre-defined template for a single task. Operators define what gets done. |
| **Task** | A specific instance of an operator. Tasks are the basic units of execution in Airflow. |
| **Scheduler** | The component responsible for triggering scheduled workflows and submitting tasks to the executor. |
| **Executor** | The component responsible for running tasks. |
| **Webserver** | The user interface of Airflow. |
| **Metadata Database** | A database that stores the state of all your workflows. |

## Introduction to Docker and Poetry

In this guide, we will use **Docker** and **Poetry** to create a modern, reproducible, and isolated development environment for Airflow.

### What is Docker?

**Docker** is a containerization platform that packages applications and their dependencies into lightweight, portable containers. This solves the "it works on my machine" problem by ensuring that your Airflow environment runs consistently everywhere.

### What is Poetry?

**Poetry** is a tool for dependency management and packaging in Python. It allows you to declare the libraries your project needs and it will manage them for you. This ensures that you have a consistent and reproducible set of dependencies for your Airflow project.

## Setting Up Your Local Airflow Environment

We will use a setup script to automate the process of creating your Dockerized Airflow environment.

### Prerequisites

- **Docker and Docker Compose:** Make sure you have Docker and Docker Compose installed on your system. You can find installation instructions in the `docker_fundamentals_guide.md`.
- **Poetry:** A Python dependency management tool.

### Installation Steps

1.  **Run the Setup Script:**

    Execute the `setup-docker-airflow.sh` script in your terminal. This script will:
    - Check for Docker, Docker Compose, and Poetry installations.
    - Create the necessary project structure (`dags`, `plugins`, `logs` directories).
    - Set up the `.env` file with the correct user permissions.
    - Initialize the Poetry project and install dependencies.
    - Pull the required Docker images.
    - Initialize the Airflow database.
    - Start all Airflow services using Docker Compose.

    ```bash
    ./setup-docker-airflow.sh
    ```

2.  **Access the Airflow UI:**

    Once the script finishes, you can access the Airflow UI by navigating to `http://localhost:8080` in your web browser. The default credentials are:
    - **Username:** `admin`
    - **Password:** `admin123`

## Understanding the Dockerized Setup

Our setup consists of several key files:

- **`docker-compose.yml`:** This file defines the multi-container Docker application. It specifies the different services that make up our Airflow environment, including the webserver, scheduler, worker, triggerer, and PostgreSQL database.
- **`Dockerfile`:** This file contains the instructions for building a custom Airflow image. We use it to extend the official Airflow image with our project's specific Python dependencies, which are managed by Poetry.
- **`pyproject.toml`:** This is the configuration file for Poetry. It lists all the Python libraries that our Airflow project depends on.
- **`.env`:** This file stores environment variables for our Docker Compose setup, such as user IDs and credentials.

Your DAG files, located in the `dags` directory on your local machine, are mounted as a volume into the Airflow containers. This means that any changes you make to your DAGs locally will be reflected inside the running containers, allowing for a seamless development experience.

## Your First Airflow DAG

Create a new file named `beginner_tutorial_dag.py` in your `dags` directory with the following code:

```python
"""
Beginner Tutorial DAG - A simple example to demonstrate Airflow concepts
"""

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
    'beginner_tutorial_dag',
    default_args=default_args,
    description='A beginner tutorial DAG demonstrating basic concepts',
    schedule=timedelta(days=1),
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['tutorial', 'beginner'],
) as dag:

    print_date = BashOperator(
        task_id='print_date',
        bash_command='date',
    )

    def greet():
        print("Hello from Airflow!")
        return "Greeting completed"

    greet_task = PythonOperator(
        task_id='greet_task',
        python_callable=greet,
    )

    print_date >> greet_task
```

Once you save this file, the Airflow scheduler, running in its Docker container, will automatically pick it up. You can then enable the DAG in the Airflow UI and trigger a manual run.

## Exploring Advanced Concepts

Create another file named `advanced_concepts_dag.py` in your `dags` directory to explore more advanced features like branching and XComs.

```python
"""
Advanced Concepts DAG - Demonstrates more Airflow features
"""

from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.dummy import DummyOperator
import random

default_args = {
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    'advanced_concepts_dag',
    default_args=default_args,
    description='Advanced Airflow concepts demonstration',
    schedule='0 12 * * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['tutorial', 'advanced'],
) as dag:

    start = DummyOperator(task_id='start')

    def choose_branch():
        return 'process_a' if random.random() > 0.5 else 'process_b'

    branch_task = BranchPythonOperator(
        task_id='branch_decision',
        python_callable=choose_branch,
    )

    process_a = BashOperator(task_id='process_a', bash_command='echo "Processing A"')
    process_b = BashOperator(task_id='process_b', bash_command='echo "Processing B"')

    join = DummyOperator(task_id='join', trigger_rule='none_failed_min_one_success')

    start >> branch_task >> [process_a, process_b] >> join

```

## Conclusion and Next Steps

Congratulations! You now have a robust, containerized Airflow environment managed with Docker and Poetry. This setup is not only great for learning but also provides a solid foundation for building production-ready data pipelines.

Here are some next steps:

- **Manage your environment:** Use `docker-compose up -d` to start your Airflow services and `docker-compose down` to stop them.
- **Explore the Docker setup:** Familiarize yourself with the `docker-compose.yml` and `Dockerfile` to understand how the environment is built and configured.
- **Add new dependencies:** To add new Python libraries, simply add them to your `pyproject.toml` and rebuild your Docker image with `docker-compose build`.

## References

1.  [Apache Airflow Official Documentation](https://airflow.apache.org/docs/apache-airflow/stable/index.html)
2.  [Docker Documentation](https://docs.docker.com/)
3.  [Poetry Documentation](https://python-poetry.org/docs/)

