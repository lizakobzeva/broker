from setuptools import find_packages, setup

setup(
    name="broker-client",
    version="1.0.0",
    description="Python SDK for the Study Message Broker",
    packages=find_packages(),
    install_requires=["httpx>=0.27.0"],
    python_requires=">=3.9",
)
