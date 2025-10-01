# Docker Fundamentals for Beginners

A comprehensive guide to understanding Docker concepts and containerization, designed specifically for beginners who want to learn Docker alongside Apache Airflow.


## Table of Contents

1. [What is Docker?](#what-is-docker)
2. [Why Use Docker?](#why-use-docker)
3. [Core Docker Concepts](#core-docker-concepts)
4. [Installing Docker](#installing-docker)
5. [Basic Docker Commands](#basic-docker-commands)
6. [Working with Docker Images](#working-with-docker-images)
7. [Docker Containers in Practice](#docker-containers-in-practice)
8. [Docker Compose Introduction](#docker-compose-introduction)
9. [Docker for Airflow Development](#docker-for-airflow-development)
10. [Best Practices](#best-practices)

## What is Docker?

**Docker** is a containerization platform that allows you to package applications and their dependencies into lightweight, portable containers. Think of a container as a standardized shipping box that contains everything needed to run your application - code, runtime, system tools, libraries, and settings.

> **Analogy:** Imagine you're moving to a new house. Instead of packing each item separately and hoping everything works in the new environment, you pack everything into standardized containers that work the same way regardless of where they're placed.

### Key Benefits of Containerization

Docker solves the classic "it works on my machine" problem by ensuring that applications run consistently across different environments - from your laptop to production servers.

## Why Use Docker?

Docker provides several compelling advantages for modern software development:

| Benefit | Description | Example |
|---------|-------------|---------|
| **Consistency** | Applications run the same way everywhere | Your Airflow setup works identically on Windows, Mac, and Linux |
| **Isolation** | Applications don't interfere with each other | Multiple Python versions can coexist without conflicts |
| **Portability** | Easy to move between environments | Deploy the same container from development to production |
| **Efficiency** | Lightweight compared to virtual machines | Start containers in seconds, not minutes |
| **Scalability** | Easy to scale applications up or down | Run multiple Airflow workers with a single command |
| **Version Control** | Infrastructure as code | Track changes to your environment setup |

## Core Docker Concepts

Understanding these fundamental concepts is essential for working with Docker effectively.

### Images vs Containers

- **Docker Image**: A read-only template containing application code, dependencies, and configuration. Think of it as a blueprint or recipe.
- **Docker Container**: A running instance of an image. Multiple containers can be created from the same image.

```
Image (Blueprint) → Container (Running Instance)
    Recipe       →     Actual Cake
```

### Dockerfile

A **Dockerfile** is a text file containing instructions to build a Docker image. It's like a recipe that tells Docker how to create your application environment.

```dockerfile
# Example Dockerfile structure
FROM python:3.11          # Base image
WORKDIR /app              # Set working directory
COPY requirements.txt .   # Copy dependency file
RUN pip install -r requirements.txt  # Install dependencies
COPY . .                  # Copy application code
CMD ["python", "app.py"]  # Command to run when container starts
```

### Docker Registry

A **Docker Registry** is a storage and distribution system for Docker images. The most popular public registry is **Docker Hub**, but you can also use private registries.

### Volumes and Bind Mounts

- **Volumes**: Docker-managed storage that persists data beyond container lifecycle
- **Bind Mounts**: Direct mapping between host filesystem and container filesystem

## Installing Docker

### Prerequisites

- **Operating System**: Windows 10/11, macOS, or Linux
- **System Requirements**: 
  - 4GB RAM minimum (8GB recommended)
  - Virtualization enabled in BIOS/UEFI

### Installation Steps

#### Windows & macOS
1. Download **Docker Desktop** from [docker.com](https://www.docker.com/products/docker-desktop)
2. Run the installer and follow the setup wizard
3. Restart your computer when prompted
4. Launch Docker Desktop and complete the initial setup

#### Linux (Ubuntu/Debian)
```bash
# Update package index
sudo apt update

# Install required packages
sudo apt install apt-transport-https ca-certificates curl gnupg lsb-release

# Add Docker's official GPG key
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /usr/share/keyrings/docker-archive-keyring.gpg

# Add Docker repository
echo "deb [arch=amd64 signed-by=/usr/share/keyrings/docker-archive-keyring.gpg] https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

# Install Docker Engine
sudo apt update
sudo apt install docker-ce docker-ce-cli containerd.io

# Add your user to docker group (optional, avoids using sudo)
sudo usermod -aG docker $USER
```

### Verify Installation

```bash
# Check Docker version
docker --version

# Run hello-world container
docker run hello-world

# Check Docker system info
docker system info
```

## Basic Docker Commands

Master these essential commands to work effectively with Docker.

### Image Management

```bash
# List local images
docker images

# Pull an image from registry
docker pull python:3.11

# Build image from Dockerfile
docker build -t my-app:latest .

# Remove an image
docker rmi image-name:tag

# Search for images on Docker Hub
docker search python
```

### Container Management

```bash
# Run a container
docker run -it python:3.11 bash

# List running containers
docker ps

# List all containers (including stopped)
docker ps -a

# Stop a running container
docker stop container-id

# Start a stopped container
docker start container-id

# Remove a container
docker rm container-id

# Execute command in running container
docker exec -it container-id bash
```

### Common Run Options

```bash
# Run container in background (detached)
docker run -d nginx

# Map ports (host:container)
docker run -p 8080:80 nginx

# Mount volume
docker run -v /host/path:/container/path nginx

# Set environment variables
docker run -e ENV_VAR=value nginx

# Name your container
docker run --name my-container nginx

# Remove container when it stops
docker run --rm nginx
```

## Working with Docker Images

### Creating Your First Dockerfile

Let's create a simple Python application container:

```dockerfile
# Use official Python runtime as base image
FROM python:3.11-slim

# Set working directory in container
WORKDIR /app

# Copy requirements file
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Expose port 8000
EXPOSE 8000

# Set environment variable
ENV PYTHONPATH=/app

# Command to run when container starts
CMD ["python", "main.py"]
```

### Building and Running Your Image

```bash
# Build the image
docker build -t my-python-app:1.0 .

# Run the container
docker run -p 8000:8000 my-python-app:1.0

# Run with volume mount for development
docker run -p 8000:8000 -v $(pwd):/app my-python-app:1.0
```

## Docker Compose Introduction

**Docker Compose** is a tool for defining and running multi-container Docker applications using a YAML file.

### Why Use Docker Compose?

- **Multi-container orchestration**: Manage multiple related containers
- **Environment consistency**: Reproducible development environments
- **Easy configuration**: Define everything in a single YAML file
- **Network management**: Automatic container networking

### Basic docker-compose.yml Structure

```yaml
version: '3.8'

services:
  web:
    build: .
    ports:
      - "8000:8000"
    volumes:
      - .:/app
    environment:
      - DEBUG=1
    depends_on:
      - db

  db:
    image: postgres:13
    environment:
      POSTGRES_DB: myapp
      POSTGRES_USER: user
      POSTGRES_PASSWORD: password
    volumes:
      - postgres_data:/var/lib/postgresql/data

volumes:
  postgres_data:
```

### Docker Compose Commands

```bash
# Start all services
docker-compose up

# Start in background
docker-compose up -d

# Stop all services
docker-compose down

# View logs
docker-compose logs

# Execute command in service
docker-compose exec web bash

# Build/rebuild services
docker-compose build
```

## Docker for Airflow Development

Docker is particularly valuable for Airflow development because it:

1. **Eliminates dependency conflicts**: Each component runs in isolation
2. **Simplifies setup**: No need to install Airflow directly on your system
3. **Matches production**: Use the same containers in development and production
4. **Easy scaling**: Add workers or other components easily

### Airflow Docker Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Webserver     │    │    Scheduler    │    │     Worker      │
│   Container     │    │    Container    │    │   Container     │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────────┐
                    │    Database     │
                    │   Container     │
                    └─────────────────┘
```

## Best Practices

### Dockerfile Best Practices

1. **Use official base images**: Start with trusted, maintained images
2. **Minimize layers**: Combine RUN commands when possible
3. **Use .dockerignore**: Exclude unnecessary files from build context
4. **Don't run as root**: Create and use non-root users
5. **Use multi-stage builds**: Reduce final image size

### Security Best Practices

1. **Keep images updated**: Regularly update base images
2. **Scan for vulnerabilities**: Use tools like `docker scan`
3. **Use secrets management**: Don't hardcode sensitive data
4. **Limit container privileges**: Use `--user` flag when running containers

### Development Workflow

1. **Use bind mounts for development**: Enable live code reloading
2. **Use named volumes for data**: Persist important data
3. **Tag your images**: Use meaningful version tags
4. **Clean up regularly**: Remove unused images and containers

### Useful Commands for Cleanup

```bash
# Remove all stopped containers
docker container prune

# Remove unused images
docker image prune

# Remove unused volumes
docker volume prune

# Remove everything unused
docker system prune

# See disk usage
docker system df
```

## Next Steps

Now that you understand Docker fundamentals, you're ready to:

1. **Set up Airflow with Docker**: Use the official Airflow Docker setup
2. **Create custom Airflow images**: Add your own dependencies and configurations
3. **Use Docker Compose for Airflow**: Orchestrate multiple Airflow components
4. **Deploy to production**: Use container orchestration platforms like Kubernetes

The combination of Docker and Airflow provides a powerful, scalable platform for workflow orchestration that's consistent across all environments.
