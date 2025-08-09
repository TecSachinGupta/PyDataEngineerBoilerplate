# Makefile for PySpark Repository

.PHONY: install test clean lint format setup

# Install dependencies
install:
	pip install -r requirements.txt

# Run tests
test:
	pytest tests/ -v

# Clean build artifacts
clean:
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info/

# Lint code
lint:
	flake8 src/ tests/
	black --check src/ tests/

# Format code
format:
	black src/ tests/
	isort src/ tests/

# Setup development environment
setup: install
	pre-commit install
	jupyter contrib nbextension install --user

# Run Jupyter
notebook:
	jupyter notebook src/notebooks/
