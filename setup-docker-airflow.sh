#!/bin/bash

# Airflow Docker Setup Script
# This script helps beginners set up Airflow with Docker and Poetry

set -e  # Exit on any error

echo "🚀 Setting up Apache Airflow with Docker and Poetry"
echo "=================================================="

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if Docker is installed
check_docker() {
    print_status "Checking Docker installation..."
    if ! command -v docker &> /dev/null; then
        print_error "Docker is not installed. Please install Docker first."
        echo "Visit: https://docs.docker.com/get-docker/"
        exit 1
    fi
    
    if ! docker info &> /dev/null; then
        print_error "Docker daemon is not running. Please start Docker."
        exit 1
    fi
    
    print_success "Docker is installed and running"
}

# Check if Docker Compose is installed
check_docker_compose() {
    print_status "Checking Docker Compose installation..."
    if ! command -v docker-compose &> /dev/null && ! docker compose version &> /dev/null; then
        print_error "Docker Compose is not installed. Please install Docker Compose."
        echo "Visit: https://docs.docker.com/compose/install/"
        exit 1
    fi
    print_success "Docker Compose is available"
}

# Check if Poetry is installed
check_poetry() {
    print_status "Checking Poetry installation..."
    if ! command -v poetry &> /dev/null; then
        print_warning "Poetry is not installed. Installing Poetry..."
        curl -sSL https://install.python-poetry.org | python3 -
        export PATH="$HOME/.local/bin:$PATH"
        
        if ! command -v poetry &> /dev/null; then
            print_error "Failed to install Poetry. Please install manually."
            echo "Visit: https://python-poetry.org/docs/#installation"
            exit 1
        fi
    fi
    print_success "Poetry is installed"
}

# Create project structure
create_project_structure() {
    print_status "Creating project structure..."
    
    # Create directories
    mkdir -p dags plugins logs config tests
    
    # Create __init__.py files
    touch dags/__init__.py plugins/__init__.py tests/__init__.py
    
    # Create .gitignore
    cat > .gitignore << 'EOF'
# Byte-compiled / optimized / DLL files
__pycache__/
*.py[cod]
*$py.class

# Airflow
logs/
airflow.cfg
airflow.db
airflow-webserver.pid
standalone_admin_password.txt

# Docker
.env

# Poetry
poetry.lock

# IDE
.vscode/
.idea/
*.swp
*.swo

# OS
.DS_Store
Thumbs.db

# Virtual environments
venv/
.venv/
env/

# Testing
.coverage
htmlcov/
.pytest_cache/
.tox/

# Documentation
site/
EOF
    
    print_success "Project structure created"
}

# Set up environment file
setup_environment() {
    print_status "Setting up environment configuration..."
    
    # Get current user ID for Linux/macOS
    if [[ "$OSTYPE" == "linux-gnu"* ]] || [[ "$OSTYPE" == "darwin"* ]]; then
        AIRFLOW_UID=$(id -u)
    else
        AIRFLOW_UID=50000
    fi
    
    # Create .env file
    cat > .env << EOF
# Airflow Docker Environment Configuration
AIRFLOW_UID=${AIRFLOW_UID}
AIRFLOW_PROJ_DIR=.
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin123
_PIP_ADDITIONAL_REQUIREMENTS=
AIRFLOW__CORE__LOAD_EXAMPLES=false
AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true
EOF
    
    print_success "Environment file created (.env)"
}

# Initialize Poetry project
init_poetry() {
    print_status "Initializing Poetry project..."
    
    if [ ! -f "pyproject.toml" ]; then
        print_warning "pyproject.toml not found. Please ensure it exists in the current directory."
        return 1
    fi
    
    # Install dependencies
    poetry install
    
    print_success "Poetry dependencies installed"
}

# Pull Docker images
pull_docker_images() {
    print_status "Pulling Docker images (this may take a few minutes)..."
    
    # Use docker-compose or docker compose based on availability
    if command -v docker-compose &> /dev/null; then
        COMPOSE_CMD="docker-compose"
    else
        COMPOSE_CMD="docker compose"
    fi
    
    $COMPOSE_CMD pull
    
    print_success "Docker images pulled successfully"
}

# Initialize Airflow database
init_airflow() {
    print_status "Initializing Airflow database..."
    
    # Use docker-compose or docker compose based on availability
    if command -v docker-compose &> /dev/null; then
        COMPOSE_CMD="docker-compose"
    else
        COMPOSE_CMD="docker compose"
    fi
    
    $COMPOSE_CMD up airflow-init
    
    print_success "Airflow database initialized"
}

# Start Airflow services
start_airflow() {
    print_status "Starting Airflow services..."
    
    # Use docker-compose or docker compose based on availability
    if command -v docker-compose &> /dev/null; then
        COMPOSE_CMD="docker-compose"
    else
        COMPOSE_CMD="docker compose"
    fi
    
    $COMPOSE_CMD up -d
    
    print_success "Airflow services started"
    
    echo ""
    echo "🎉 Airflow is now running!"
    echo "================================"
    echo "Web UI: http://localhost:8080"
    echo "Username: admin"
    echo "Password: admin123"
    echo ""
    echo "To stop Airflow: $COMPOSE_CMD down"
    echo "To view logs: $COMPOSE_CMD logs -f"
    echo "To restart: $COMPOSE_CMD restart"
}

# Main execution
main() {
    echo "Starting setup process..."
    echo ""
    
    check_docker
    check_docker_compose
    check_poetry
    create_project_structure
    setup_environment
    init_poetry
    pull_docker_images
    init_airflow
    start_airflow
    
    echo ""
    print_success "Setup completed successfully! 🎉"
    echo ""
    echo "Next steps:"
    echo "1. Open http://localhost:8080 in your browser"
    echo "2. Log in with admin/admin123"
    echo "3. Start creating your DAGs in the 'dags/' directory"
    echo "4. Check out the tutorial materials to learn more"
}

# Run main function
main "$@"
