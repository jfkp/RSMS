# RSMS — Documentation Projet

## Vue d'ensemble

Ce repository contient les **3 bundles Databricks** du projet RSMS, les pipelines **Azure DevOps** pour le CI/CD, et les **tests pytest**.

```
deployment/
├── README.md                        ← ce fichier
├── azure-pipelines.yml              ← index / documentation
├── azure-pipelines-sdp.yml          ← pipeline Lakeflow SDP (SQL)
├── azure-pipelines-dlt.yml          ← pipeline Lakeflow DLT (Python)
├── azure-pipelines-classic.yml      ← pipeline Classic PySpark (Job)
└── azure-pipelines-tests.yml        ← pipeline Tests pytest
```
