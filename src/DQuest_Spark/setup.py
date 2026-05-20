from setuptools import setup

REQUIRED_PACKAGES = [
    "pyspark>=3.5.0",
    "pandas>=1.5.0",
    "Jinja2>=3.1.0",
    "packaging>=23.2,<24.3"
]

setup(
    name="dquest_pkg",
    version="0.1.0",
    packages=[
        "dquest_pkg",
        "dquest_pkg.config",
        "dquest_pkg.table_definitions",
        "dquest_pkg.processor",
        "dquest_pkg.storage",
        "dquest_pkg.utils",
        "dquest_pkg.scripts"
    ],
    package_dir={
        "dquest_pkg": "src/dquest_pkg",
        "dquest_pkg.config": "config",
        "dquest_pkg.table_definitions": "table_definitions",
        "dquest_pkg.processor": "src/processor",
        "dquest_pkg.storage": "src/storage",
        "dquest_pkg.utils": "src/utils",
        "dquest_pkg.scripts": "scripts"
    },
    install_requires=REQUIRED_PACKAGES,
    python_requires=">=3.8",
    include_package_data=True,
    package_data={
        "dquest_pkg.config": ["*.py", "config.json"],
        "dquest_pkg.table_definitions": ["*.py"],
        "dquest_pkg.processor": ["*.py", "!*(Clone)*.py"],
        "dquest_pkg.storage": ["*.py"],
        "dquest_pkg.utils": ["*.py"],
        "dquest_pkg.scripts": ["*.py"]
    }
)