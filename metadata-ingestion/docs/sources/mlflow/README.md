## Overview

MLflow is a machine learning platform. Learn more in the [official MLflow documentation](https://mlflow.org/).

The DataHub integration for MLflow covers registered models, model versions, experiments, and runs, together with run-to-model lineage. It also captures tags and stateful deletion detection.

Note that MLflow features are not ingested as DataHub `MlFeature` entities: MLflow's tracking API does not record feature-to-column provenance, so the connector has nothing to read for that aspect. Models are also not linked to their training datasets at the model level (`mlModelTrainingData` is not populated), though run-level dataset lineage is captured — see `Dataset Input` in the Concept Mapping below.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| `"mlflow"` | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | |
| [Registered Model](https://mlflow.org/docs/latest/model-registry/#registered-model) | [ML Model Group](../../metamodel/entities/mlModelGroup.md) (subtype: —) | Named after the Registered Model (e.g. `my_mlflow_model`) |
| [Model Version](https://mlflow.org/docs/latest/model-registry/#model-version) | [ML Model](../../metamodel/entities/mlModel.md) (subtype: —) | Named `{registered_model_name}{model_name_separator}{version}` (e.g. `my_mlflow_model_1`); linked to its Model Group, its training Run and a shared Version Set |
| [Model Stage](https://mlflow.org/docs/latest/model-registry/#deprecated-using-model-stages) | [Tag](../../metamodel/entities/tag.md) (subtype: —) | `mlflow_production`, `mlflow_staging`, `mlflow_archived`, `mlflow_none`; each Model Version gets the tag of its current stage |
| [Experiment](https://mlflow.org/docs/latest/tracking/#experiments) | [Container](../../metamodel/entities/container.md) (subtype: `ML Experiment`) | |
| [Run](https://mlflow.org/docs/latest/tracking/#runs) | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `ML Training Run`) | In its Experiment container; carries params, metrics and run result, with an output edge to the Model Version it produced |
| Run user | [Platform Resource](../../metamodel/entities/platformResource.md) (subtype: —) | Resource type `user`; used as the actor of the Run's `created` stamp |
| Run dataset input (`mlflow.log_input()`) | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Emitted on the `mlflow` platform and linked to the Run via `dataProcessInstanceInput`; for non-local sources mapped to a platform it gets `COPY` upstream lineage to the dataset on that platform |
| Dataset on the mapped platform | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Written (name, schema, tags as properties) only with `materialize_dataset_inputs` (default `false`); otherwise only referenced as the upstream, with its subtype set by that platform's own source |
