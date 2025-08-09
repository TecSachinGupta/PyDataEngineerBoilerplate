from setuptools import setup, find_packages

setup(
    name="pyspark-repository",
    version="0.1.0",
    description="PySpark code snippets and utilities repository",
    author="Data Engineering Team",
    packages=find_packages(),
    install_requires=[
        "pyspark>=3.4.0",
        "pandas>=1.5.0",
        "numpy>=1.21.0",
        "PyYAML>=6.0",
        "python-dotenv>=0.19.0",
    ],
    python_requires=">=3.8",
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
    ],
)
