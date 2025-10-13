from setuptools import setup, find_packages

setup(
    name="site360ai-planning",
    version="0.1.0",
    packages=find_packages(),
    install_requires=[
        "fastapi>=0.104.0",
        "uvicorn>=0.23.2",
        "pydantic>=2.4.2",
        "psycopg2-binary>=2.9.9",
        "python-dotenv>=1.0.0",
        "pymoo>=0.6.0",
        "numpy>=1.24.0",
        "pydantic-settings>=2.0.3",
        "sqlalchemy>=2.0.23",
        "optuna>=3.0.0"
    ],
)
