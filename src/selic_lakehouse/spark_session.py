"""Sessão Spark da tarefa. O job serverless já deixa uma sessão ativa."""

from __future__ import annotations


def obter_spark():
    from pyspark.sql import SparkSession

    sessao = SparkSession.getActiveSession()
    if sessao is not None:
        return sessao
    return SparkSession.builder.getOrCreate()
