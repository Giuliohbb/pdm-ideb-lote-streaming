"""Empacota ideb_dataflow para os workers do Dataflow (--setup_file ./setup.py).

As dependências (requests, urllib3, google-auth) já vêm com apache-beam[gcp]; não há nada a instalar
além do próprio pacote, o que deixa a partida dos workers rápida."""
import setuptools

setuptools.setup(
    name="ideb-dataflow",
    version="3.0.0",
    description="Trabalho 3 PDM/UFG: escolas prontas -> API de predição (Cloud Run) -> BigQuery",
    packages=setuptools.find_packages(include=["ideb_dataflow", "ideb_dataflow.*"]),
    install_requires=[],
)
