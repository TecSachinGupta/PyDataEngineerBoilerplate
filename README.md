# PySpark Repository Template

A comprehensive template repository for organizing PySpark code snippets, utilities, and Jupyter notebooks.

## Structure

```
.
├── src/                    # Main source code
│   ├── utilities/         # Reusable utilities and code snippets
│   ├── configs/          # Configuration files
│   ├── jobs/             # Spark job definitions
│   ├── schemas/          # Data schemas
│   └── notebooks/        # Jupyter notebooks
├── tests/                # Test cases
├── docs/                 # Documentation
├── templates/            # Template files
└── assets/              # Static assets and sample data
```

## Quick Start

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Set up environment:
```bash
export SPARK_HOME=/path/to/spark
export PYTHONPATH=$PYTHONPATH:$(pwd)/src
```

3. Run tests:
```bash
pytest tests/
```

4. Start Jupyter:
```bash
jupyter notebook src/notebooks/
```

## Usage Examples

See the `src/notebooks/examples/` directory for practical examples.
