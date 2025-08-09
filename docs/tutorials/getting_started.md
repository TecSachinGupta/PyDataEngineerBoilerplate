# Getting Started with PySpark Repository

This guide will help you get started with the PySpark repository template.

## Prerequisites

- Python 3.8+
- Java 8 or 11
- Apache Spark 3.4+

## Installation

1. Clone the repository:
```bash
git clone <your-repo-url>
cd pyspark-repository
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. Set environment variables:
```bash
export SPARK_HOME=/path/to/spark
export PYTHONPATH=$PYTHONPATH:$(pwd)/src
```

## Quick Start

### Running a Sample Job

```python
from src.jobs.sample_etl_job import SampleETLJob

job = SampleETLJob(env="dev")
job.run(
    input_path="./assets/data/sample/sample_users.csv",
    output_path="./output/processed_users"
)
```

### Using Utilities

```python
from src.utilities.spark_utils.session import create_spark_session
from src.utilities.io.readers import DataReader

spark = create_spark_session(app_name="MyApp")
reader = DataReader(spark)
df = reader.read_csv("./assets/data/sample/sample_users.csv")
df.show()
```

### Working with Notebooks

Start Jupyter:
```bash
jupyter notebook src/notebooks/
```

Check out the examples in `src/notebooks/examples/`.

## Next Steps

- Explore the utilities in `src/utilities/`
- Create your own jobs using templates in `templates/`
- Run tests with `pytest tests/`
- Check out more examples in the documentation
