---
title: Configuring Remote Executor
description: Learn how to set up, deploy, and configure Remote Executors in your environment
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Configuring Remote Executor

<FeatureAvailability saasOnly />

## Overview

This guide will walk you through the process of setting up Remote Executors in your environment, including:

1. Understanding Remote Executors and Pools
2. Configuration prerequisites
3. Creating and managing Executor Pools
4. Deploying Remote Executors in your environment
5. Assigning Ingestion Sources to Pools

## Understanding Remote Executors and Pools

A Remote Executor Pool provides a way to organize and manage your Remote Executors in DataHub. Here's how they work:

- A **Remote Executor Pool** (or **Pool**) is a logical grouping of one or more Remote Executors
- Each **Remote Executor** in a Pool automatically reports its status and health
- Each **Ingestion Source** can be assigned to a specific Pool
- One Pool can be designated as the **Default Pool** for new Ingestion Sources
- Multiple Pools can be created for different purposes (e.g., by region, department, or workload type)

## Configuration Prerequisites

Before deploying a Remote Executor, ensure you have the following:

1. **DataHub Cloud**

   - A DataHub User with the **Manage Metadata Ingestion** Platform privilege (recipes run as Python on the executor — see [Ingestion executor security](/docs/docker/ingestion-executor-security.md))
   - A DataHub Remote Executor Access Token (generate from **Settings > Access Tokens > Generate new token > Remote Executor**)
   - Your DataHub Cloud URL (e.g., `<your-company>.acryl.io/gms`). **NOTE:** you MUST include the trailing `/gms` when configuring the executor.

2. **Deployment Environment**

   - Access to your deployment platform (AWS ECS or Kubernetes)
   - Necessary permissions to create resources

3. **Network Connectivity**

   The Remote Executor requires **outbound** HTTPS (port 443) connectivity only — no inbound connectivity is needed. Ensure the following endpoints are reachable from your deployment environment:

   - `https://<your-company>.acryl.io/*` — DataHub GMS API
   - `https://sqs.*.amazonaws.com/*` — AWS SQS, used for remote execution task dispatch (not needed when the executor uses the Kafka channel)
   - A Python package index—for production, prefer an **internal mirror** (with egress or firewall rules that enforce your supply-chain policy rather than open access to arbitrary public indexes). Setup: [Using a private package index](../remote-executor/private-package-index.md). Background: [Ingestion executor security and hardening](/docs/docker/ingestion-executor-security.md).
   - A container registry hosting the DataHub Remote Executor image (e.g., AWS ECR or `docker.datahub.com`)

4. **Registry Access**
   - Permission for your deployment to pull the Remote Executor image, set up as described in [Getting the executor image](#getting-the-executor-image)

## Creating and Managing Executor Pools

Complete the following steps to create a new Executor Pool from the DataHub Cloud UI:

1. Navigate to the **Data Sources** section on the left sidebar
2. Click the **Executors** tab and click **Create**

<p align="center">
  <img width="90%"  src="https://github.com/datahub-project/static-assets/blob/main/imgs/remote-executor/pool-list-before.png?raw=true"/>
</p>

3. Configure Pool settings:
   - **Pool Identifier**: A unique identifier for this Pool
   - **Description**: Purpose or details about the Pool
   - **Default Pool**: Optionally set as the Default Pool for new Ingestion Sources

<p align="center">
  <img width="85%"  src="https://github.com/datahub-project/static-assets/blob/main/imgs/remote-executor/configure-pool-modal.png?raw=true"/>
</p>

4. Click **Create** to provision the Pool

## Deploying Remote Executors in Your Environment

Once you have created an Executor Pool in DataHub Cloud, you are now ready to deploy an Executor within your environment.

:::note
Work with DataHub team to receive deployment templates specific to your environment (Helm charts, CloudFormation, or Terraform) for deploying Remote Executors in this Pool.
:::

:::caution DataHub Cloud instances on GCP
The executor must use the same channel as its Executor Pool, or it does not receive work. DataHub Cloud instances deployed on Google Cloud Platform (GCP) can create Executor Pools on the Kafka channel. The **Channel** column in **Data Sources > Executors** shows the channel of each pool (`SQS` or `KAFKA`).

For pools on the Kafka channel, use Remote Executor v2.3.0 or later (Helm chart 0.0.70 or later) and set:

- **Helm:** `--set global.datahub.executor.channel="KAFKA"` (default: `SQS`) in the `helm install` command in [Deploy on Kubernetes](#deploy-on-kubernetes).
- **Docker or ECS:** the environment variable `DATAHUB_EXECUTOR_MODE=kafka-worker` (instead of `worker`).

To move an existing pool from SQS to Kafka, follow [Removing the SQS Dependency](../remote-executor/removing-sqs-dependency.md). Do not change the channel of a running executor outside that procedure.
:::

### Getting the executor image

The Remote Executor image is hosted in a private DataHub Cloud container registry. Whatever you deploy on, the principal that pulls the image needs to be allowed first.

**On AWS (ECS, EKS, or Docker on EC2):** from DataHub Cloud v2.5, allow your AWS account in the DataHub UI. Go to **Settings > Platform > Image Registry Access**, click **Add principal** and enter your 12-digit AWS account ID. The grant shows **Granted** once the registry has been updated, usually within a minute, together with the repository URIs your account may pull from. One grant covers every DataHub instance you run, so there is no need to repeat it per instance. If your security policy requires it, you can restrict the grant to one IAM role instead of the whole account. Grants can be revoked or deleted from the same page, and the page tells you when your instance has reached its number of allowed principals and how to raise it.

The page is absent on earlier versions, and some instances show it with a note that image registry access is managed by DataHub support. In both cases, or if your deployment needs something the page does not offer, share your AWS account ID with your DataHub Cloud representative. Either way, the result is the same: your AWS account can pull the Remote Executor container image.

**On Google Cloud:** provide the cluster's IAM service account to your DataHub Cloud representative.

**Elsewhere:** contact the DataHub team for the requirements of your platform.

### Custom images with additional connectors

Remote Executor (`datahub-executor`) images use the same **bundled venv** mechanism as DataHub Core **`datahub-actions`**: connector installs are baked under `/opt/datahub/venvs` at **image build** time via variables such as `BUNDLED_VENV_PLUGINS` and `BUNDLED_CLI_VERSION`. To run sources that need extra dependencies, work with DataHub Cloud for an image built with your plugin list. Details: [Bundled ingestion virtual environments](/docs/docker/bundled-ingestion-venvs.md).

### Deploy on Amazon ECS

DataHub Cloud Remote Executors run on AWS ECS/Fargate. You can provision the deployment with either **CloudFormation** or **Terraform** — the AWS setup below is the same for both; choose your tool in the tabs under step 3.

1. **Registry Access**

Allow the AWS account that runs the ECS tasks to pull the image, as described in [Getting the executor image](#getting-the-executor-image).

2. **Prerequisites**

- An existing **VPC and subnet(s)** with outbound HTTPS egress (private subnets require a NAT gateway).
- Your **DataHub Cloud URL**, including the trailing `/gms` (e.g. `https://<your-company>.acryl.io/gms`).
- The **Executor Pool ID** you created in the DataHub UI.
- Your **DataHub Remote Executor Access Token** (generate from **Settings > Access Tokens** in the DataHub UI).

3. **Deploy**

Choose your infrastructure tool below — both provision the same ECS/Fargate stack.

<Tabs groupId="ecs-iac">
<TabItem value="cloudformation" label="CloudFormation" default>

The DataHub Team will provide a [CloudFormation Template](https://raw.githubusercontent.com/acryldata/datahub-cloudformation/master/remote-executor/datahub-executor.ecs.template.yaml) that provisions an ECS cluster with a single remote ingestion task. It also provisions an AWS role for the task, granting the permissions to read/delete from the private queue created for you and to read the secrets you specify. At minimum, the template requires:

- Deployment Location (VPC and subnet)
- DataHub Personal Access Token
- DataHub Cloud URL (e.g. `<your-company>.acryl.io/gms`)
- Executor Pool ID you set in the DataHub UI
- Optional: DataHub Cloud Remote Executor Version; defaults to latest

Optional parameters:

- Source Secrets: `SECRET_NAME=SECRET_ARN` (up to 10); separate multiple secrets by comma, e.g. `SECRET_NAME_1=SECRET_ARN_1,SECRET_NAME_2=SECRET_ARN_2`.
- Environment Variables: `ENV_VAR_NAME=ENV_VAR_VALUE` (up to 10); separate multiple by comma, e.g. `ENV_VAR_NAME_1=ENV_VAR_VALUE_1,ENV_VAR_NAME_2=ENV_VAR_VALUE_2`.

:::note
When you wire **local** secrets into the executor (ECS `SECRET_NAME=SECRET_ARN`, Kubernetes mounts, or runtime AWS/GCP Secret Manager), credentials stay in your environment and are not stored in DataHub. Reference them in ingestion source configs using `${SECRET_NAME}`. This is different from **DataHub UI Secrets** — see [Secret security considerations](#secret-security-considerations).
:::

**Deploy the stack**

```bash
# Using AWS CLI
aws --region us-east-1 cloudformation create-stack \
  --stack-name datahub-remote-executor \
  --template-body file://datahub-executor.ecs.template.yaml \
  --capabilities CAPABILITY_AUTO_EXPAND CAPABILITY_NAMED_IAM \
  --parameters ParameterKey=ExecutorPoolId,ParameterValue="remote" \
  ParameterKey=VPCID,ParameterValue="<your-vpc>" \
  ParameterKey=SubnetID,ParameterValue="<your-subnet>" \
  ParameterKey=DataHubBaseUrl,ParameterValue="https://<your-company>.acryl.io/gms" \
  ParameterKey=DataHubAccessToken,ParameterValue="<your-remote-executor-access-token>"
```

Or use the [CloudFormation Console](https://console.aws.amazon.com/cloudformation).

**Configure source secrets (optional)**

```bash
# Create a secret in AWS Secrets Manager
aws secretsmanager create-secret \
  --name my-source-secret \
  --secret-string '{"username":"user","password":"pass"}'
```

</TabItem>
<TabItem value="terraform" label="Terraform">

Use the public [`remote-ingestion-executor`](https://github.com/acryldata/datahub-terraform-modules/tree/main/remote-ingestion-executor) module. It produces the **same ECS/Fargate deployment** as the CloudFormation template — an ECS cluster, a Fargate service running the Remote Executor, IAM roles, a security group, and CloudWatch logging — configured through Terraform inputs. Requires **Terraform `~> 1.0`** and the **AWS provider `~> 5.0`**.

Store your access token in **AWS Secrets Manager** (or SSM Parameter Store as a `SecureString`) first — the module does not create it; you create the secret and reference its ARN.

Pin the module to a released tag with `?ref=`. At minimum set your GMS URL, Pool ID, and subnets, and wire the access token through **both** `secrets` (injected into the container as `DATAHUB_GMS_TOKEN`) and `task_exec_secret_arns` (grants the task-execution role permission to read it):

```hcl
resource "aws_secretsmanager_secret" "datahub_pat" {
  name = "datahub-remote-executor-pat"
}

resource "aws_secretsmanager_secret_version" "datahub_pat" {
  secret_id     = aws_secretsmanager_secret.datahub_pat.id
  secret_string = var.datahub_access_token # your Remote Executor access token
}

module "remote_executor" {
  source = "git::https://github.com/acryldata/datahub-terraform-modules.git//remote-ingestion-executor?ref=v2.4.0"

  cluster_name = "datahub-remote-executor"

  datahub = {
    url              = "https://<your-company>.acryl.io/gms"
    executor_pool_id = "remote" # the Pool ID you created in the DataHub UI
  }

  # Access token: inject it into the container AND let the task-execution
  # role read it from Secrets Manager.
  create_task_exec_iam_role = true
  task_exec_secret_arns     = [aws_secretsmanager_secret.datahub_pat.arn]
  secrets = [
    { name = "DATAHUB_GMS_TOKEN", valueFrom = aws_secretsmanager_secret.datahub_pat.arn },
  ]

  # Network placement (private subnets + NAT recommended)
  subnet_ids       = ["subnet-XXXXXXXX"]
  assign_public_ip = false
  security_group_rules = {
    egress_all = {
      type        = "egress"
      from_port   = 0
      to_port     = 0
      protocol    = "-1"
      cidr_blocks = ["0.0.0.0/0"]
    }
  }
}
```

:::note
`create_task_exec_iam_role` defaults to `false`, but the task-execution role is what lets Fargate pull the image, write logs, and read the access token — set it to `true`, or the task will not launch. Always pass the token via `secrets`, never `environment`. If your token lives in SSM Parameter Store instead of Secrets Manager, use `task_exec_ssm_param_arns` in place of `task_exec_secret_arns`.
:::

Other commonly used inputs:

| Input                                                                       | Purpose                                                                                                | Default                  |
| --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ | ------------------------ |
| `datahub.url`                                                               | DataHub Cloud GMS URL (include the trailing `/gms`)                                                    | — (**required**)         |
| `datahub.executor_pool_id`                                                  | Executor Pool ID from the DataHub UI                                                                   | `"remote"`               |
| `subnet_ids`                                                                | Subnets for the task. Required in practice — the security group's VPC is derived from the first subnet | `[]`                     |
| `assign_public_ip`                                                          | Set to `false` for private subnets with a NAT gateway                                                  | `true`                   |
| `desired_count`                                                             | Number of running executor tasks                                                                       | `1`                      |
| `cpu` / `memory`                                                            | Fargate task size (CPU units / MiB)                                                                    | `1024` / `2048`          |
| `ephemeral_storage`                                                         | Task disk, e.g. `{ size_in_gib = 20 }`                                                                 | Fargate default (20 GiB) |
| `datahub.executor_ingestions_workers` / `datahub.executor_monitors_workers` | Concurrent ingestion / monitor tasks                                                                   | `4` / `10`               |
| `datahub.image_tag`                                                         | Remote Executor image version                                                                          | pinned by the module tag |
| `environment`                                                               | Extra non-secret env vars (`[{ name, value }]`)                                                        | `[]`                     |
| `tags`                                                                      | Tags applied to all created resources                                                                  | `{}`                     |

**Apply**

```bash
terraform init
terraform plan
terraform apply
```

</TabItem>
</Tabs>

4. **Update**

Both tools update the deployment **in place** — to change the executor version or configuration, re-deploy with a new image tag. Existing resources (IAM roles, secrets) are preserved, and the ECS service performs a rolling replacement of the task.

<Tabs groupId="ecs-iac">
<TabItem value="cloudformation" label="CloudFormation" default>

Update the existing stack with the new parameters:

1. In the AWS CloudFormation Console, select your Remote Executor stack and click **Update**.
2. Choose **Replace current template** → **Upload a template file**, and upload the latest [CloudFormation Template](https://raw.githubusercontent.com/acryldata/datahub-cloudformation/master/remote-executor/datahub-executor.ecs.template.yaml).
3. Review and update parameters (e.g. `ImageTag` for a new version); unchanged parameters keep their previous values. Click **Next**.
4. Acknowledge any IAM capabilities if prompted, then **Update stack**.

:::note
Monitor the stack events to track update progress.
:::

</TabItem>
<TabItem value="terraform" label="Terraform">

Update your module inputs and re-apply:

- **New executor version** — set `datahub.image_tag` (e.g. `"v2.5.0-cloud"`), or bump the module `?ref=` tag to pick up its newer pinned default. Module tags (`v2.4.0`) and image tags (`v2.5.0-cloud`) are versioned independently.
- **Configuration changes** — edit any input (e.g. `desired_count`, `cpu`, worker counts).

Then run `terraform apply` — it shows a plan of exactly what will change before you confirm.

</TabItem>
</Tabs>

### Deploy on Kubernetes

The [datahub-executor-worker](https://executor-helm.acryl.io/index.yaml) Helm chart provides a streamlined way to deploy Remote Executors on any Kubernetes cluster, including Amazon EKS and Google GKE.

1. **Registry Access Configuration**

Allow the principal that pulls the image (on EKS, the AWS account or the node or pod IAM role; on GKE, the cluster's IAM service account) as described in [Getting the executor image](#getting-the-executor-image).

2. **Configure Access Token Secret**

Create the required secret in your Kubernetes cluster:

```bash
# Create DataHub PAT secret (required)
# Generate token from Settings > Access Tokens in DataHub UI
kubectl create secret generic datahub-access-token-secret \
  --from-literal=datahub-access-token-secret-key=<DATAHUB-ACCESS-TOKEN>
```

3. **Install Helm Chart**

Add the DataHub Cloud Helm repository and install the chart:

```bash
# Add Helm repository
helm repo add acryl https://executor-helm.acryl.io
helm repo update

# Install the chart
helm install \
  --set global.datahub.executor.pool_id="remote" \
  --set global.datahub.gms.url="https://<your-company>.acryl.io/gms" \
  acryl-executor-worker acryl/datahub-executor-worker
```

Required parameters:

- `global.datahub.executor.pool_id`: Your Executor Pool ID
- `global.datahub.gms.url`: Your DataHub Cloud URL (must include `/gms`)
- `global.datahub.executor.channel`: Set to `KAFKA` if your Executor Pool uses the Kafka channel (see [Removing the SQS Dependency](../remote-executor/removing-sqs-dependency.md))

4. **Configure Secret Mounting (Optional)**

Starting from DataHub Cloud v0.3.8.2, you can manage secrets using Kubernetes Secrets. This enables runtime secret updates without executor restarts.

Create a Kubernetes secret:

```bash
# Create source credentials (optional)
kubectl create secret generic datahub-secret-store \
  --from-literal=REDSHIFT_PASSWORD=password \
  --from-literal=SNOWFLAKE_PASSWORD=password
```

Mount the secret in your `values.yaml`:

```yaml
extraVolumes:
  - name: datahub-secret-store
    secret:
      secretName: datahub-secret-store
extraVolumeMounts:
  - mountPath: /mnt/secrets
    name: datahub-secret-store
```

To mount secrets from one or more Kubernetes Secrets, rename hyphenated keys, and combine them into `/mnt/secrets`, use `subPath`:

```yaml
extraVolumes:
  - name: snowflake-secret
    secret:
      secretName: my-snowflake-secret
  - name: postgres-secret
    secret:
      secretName: my-postgres-secret
extraVolumeMounts:
  - mountPath: /mnt/secrets/MY_SNOWFLAKE_PRIVATE_KEY
    name: snowflake-secret
    subPath: snowflake-private-key
    readOnly: true
  - mountPath: /mnt/secrets/MY_SNOWFLAKE_PRIVATE_KEY_PASSWORD
    name: snowflake-secret
    subPath: snowflake-private-key-password
    readOnly: true
  - mountPath: /mnt/secrets/SOME_POSTGRES_PASSWORD
    name: postgres-secret
    subPath: postgres-password
    readOnly: true
```

This mounts only the specified keys and renames them to valid secret names (underscores instead of hyphens).

**Naming conventions:**

- Use `UPPER_CASE` names for mounted secret files (e.g., `DB_PASSWORD`, `API_KEY`)
- Secret substitution is **case-sensitive**: `${DB_PASSWORD}` and `${db_password}` are different and must match the filename exactly
- No whitespace or special characters with the exception of underscores (see [Secret Resolution](../../secret-resolution.md))
- Secrets must be flat files directly in `/mnt/secrets/`—nested paths, relative paths, etc. are not supported

See [Kubernetes Secrets documentation](https://kubernetes.io/docs/concepts/configuration/secret/#using-secrets-as-files-from-a-pod) for more volume mount options.

:::note
Secret Configuration:

- Default mount path: `/mnt/secrets` (override with `DATAHUB_EXECUTOR_FILE_SECRET_BASEDIR`)
- Default file size limit: 1MB (override with `DATAHUB_EXECUTOR_FILE_SECRET_MAXLEN`)
- Reference secrets in ingestion recipes using `${SECRET_NAME}` syntax
- **Important**: Secret names must not contain whitespace or special characters with the exception of underscores. See [Secret Resolution](../../secret-resolution.md) for details.

:::

Example ingestion recipe using mounted secrets:

```yaml
source:
  type: redshift
  config:
    host_port: "<redshift-host:port>"
    username: connector_test
    password: "${REDSHIFT_PASSWORD}"
    # ... other configuration ...
```

For additional configuration options, refer to the [values.yaml](https://github.com/acryldata/datahub-executor-helm/blob/main/charts/datahub-executor-worker/values.yaml) file in the Helm chart repository.

### Update Kubernetes Deployment

To update your Kubernetes deployment (e.g., to deploy a new image version or modify configuration), you'll need to upgrade your existing Helm release. This process involves upgrading the Helm release with any new parameters while preserving your existing parameters.

1. **Upgrade Helm release**

```bash
# Update Helm repository
helm repo update acryl

# Upgrade your existing Helm release
# See https://helm.sh/docs/helm/helm_upgrade/ for more options
helm upgrade \
  --reuse-values \
  --set <key>="<value>" \ # if any new options need to be set
  acryl-executor-worker acryl/datahub-executor-worker
```

For configuration options, refer to the [values.yaml](https://github.com/acryldata/datahub-executor-helm/blob/main/charts/datahub-executor-worker/values.yaml) file in the Helm chart repository.

### Deploy using Docker

The Remote Executor image can be run directly using Docker, though this is not recommended for production scenarios. The following example is provided for testing purposes or as an example configuration for setting up Remote Executor in high-availability environments other than Kubernetes or AWS ECS:

1. **Registry Access Configuration**

Allow the principal that pulls the image as described in [Getting the executor image](#getting-the-executor-image).

2. **Run Docker Container**

Run the Docker container:

```bash
docker run -it \
    --env DATAHUB_GMS_URL="https://<your-company>.acryl.io" \
    --env DATAHUB_GMS_HOST="<your-company>.acryl.io" \
    --env DATAHUB_GMS_TOKEN="<token>" \
    --env DATAHUB_EXECUTOR_POOL_ID="remote" \
    --env DATAHUB_EXECUTOR_MODE=worker \
    --name acryl-executor-worker \
    <docker-image>
```

Required parameters:

- `DATAHUB_GMS_URL`: Your DataHub Cloud URL (must start with `https://`)
- `DATAHUB_GMS_HOST`: Your DataHub Cloud URL (raw domain name)
- `DATAHUB_GMS_TOKEN`: Your Remote Executor Access Token
- `DATAHUB_EXECUTOR_POOL_ID`: Your Executor Pool ID

## Checking Remote Executor status

Once you have successfully deployed the Remote Executor in your environment, DataHub will automatically begin reporting Executor Status in the UI:

<p align="center">
  <img width="90%"  src="https://github.com/datahub-project/static-assets/blob/main/imgs/remote-executor/pool-list-after.png?raw=true"/>
</p>

Each executor also sends two reports with its status, which you can open with **See more** next to the executor:

- **What it is working on**, sent with every status check-in: whether it is taking new work, how many ingestion, assertion and monitor slots are in use, which runs are waiting or running, and when it last checked for new work.
- **What it runs on**, sent about every 10 minutes: its memory and CPU limits and use, the space its working folders take up, the values of a fixed list of executor settings, how it is deployed, its Python version and the ingestion sources that come pre-installed.

Both reports are on by default. To turn one off, set its variable to `false` and restart the executor:

| Variable                                  | Default | Report                |
| ----------------------------------------- | ------- | --------------------- |
| `DATAHUB_EXECUTOR_STATUS_DETAILS_ENABLED` | `true`  | What it is working on |
| `DATAHUB_EXECUTOR_REPORT_RUNTIME`         | `true`  | What it runs on       |

Both reports need DataHub 2.4.0 or later. On an older version, the executor sends its status without them. If the executor was started before DataHub was upgraded, restart it to start sending them.

## Assigning Ingestion Sources to an Executor Pool

After you have created an Executor Pool and deployed the Remote Executor within your environment, you are now ready to configure an Ingestion Source to run in that Pool.

1. Navigate to **Manage Data Sources** in DataHub Cloud
2. Edit an existing Source, or click **Create Source** and choose a data source
3. On the **Connection Details** page, expand **Advanced Settings** and select your desired **Executor Pool**

<p align="center">
  <img width="80%"  src="https://github.com/datahub-project/static-assets/blob/main/imgs/remote-executor/ingestion-select-executor-pool.png?raw=true"/>
</p>

:::note
New Ingestion Sources will automatically use your designated Default Pool if you have assigned one. You can override this assignment when creating or editing an Ingestion Source at any time.
:::

4. Click **Save and Run** at the top of the page. The task should show as 'Running' if properly configured.

<p align="center">
  <img width="90%"  src="https://github.com/datahub-project/static-assets/blob/main/imgs/remote-executor/view-ingestion-running.png?raw=true"/>
</p>

## Mutual TLS (mTLS) for Outbound HTTPS

If DataHub Cloud GMS sits behind a proxy or load balancer that requires the client to present a certificate during the TLS handshake (mutual TLS), point the executor at a client certificate via two environment variables. The CLI / Python SDK reads these on every outbound HTTPS call, so configuring them once on the executor pod covers all of them.

| Environment variable       | Purpose                                                                                                                                                                                                                                          |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `DATAHUB_CLIENT_CERT_PATH` | Path to a PEM file containing the client certificate. The file may be a combined PEM (cert + private key) when `DATAHUB_CLIENT_KEY_PATH` is not set.                                                                                             |
| `DATAHUB_CLIENT_KEY_PATH`  | Path to a PEM file containing the private key matching `DATAHUB_CLIENT_CERT_PATH`. Required only when the cert and key live in separate files (e.g. the kubernetes `tls`-secret layout, where `tls.crt` and `tls.key` are mounted side by side). |

When both env vars are unset, no client certificate is sent — fully backwards compatible.

### Example: Kubernetes

Mount a `kubernetes.io/tls` Secret into the executor pod and point the env vars at the mount.

1. Create the TLS Secret from your cert and key files:

```bash
kubectl create secret tls datahub-executor-mtls-cert \
  --cert=client.crt \
  --key=client.key
```

2. Mount the Secret and set the env vars in your `values.yaml`:

```yaml
extraVolumes:
  - name: mtls-cert
    secret:
      secretName: datahub-executor-mtls-cert
extraVolumeMounts:
  - name: mtls-cert
    mountPath: /secrets/mtls
    readOnly: true
extraEnvs:
  - name: DATAHUB_CLIENT_CERT_PATH
    value: /secrets/mtls/tls.crt
  - name: DATAHUB_CLIENT_KEY_PATH
    value: /secrets/mtls/tls.key
```

3. Apply with `helm upgrade`. The pod restarts and presents the client cert on every outbound HTTPS call to GMS.

## Using Cloud Secret Managers

You can configure the Remote Executor to resolve secrets directly from AWS Secrets Manager or GCP Secret Manager at runtime. This lets you manage credentials in your cloud provider instead of storing them inside DataHub. Secrets resolved this way are available to all executor workflows, including ingestion and assertions.

:::note
This is different from the AWS Secrets Manager integration used by the [ECS CloudFormation deployment](#deploy-on-amazon-ecs), where secrets are wired into the executor container at deploy time via the `SECRET_NAME=SECRET_ARN` template parameter. That mechanism still works as before and requires the ECS task to be restarted whenever a secret value changes. The integration described in this section runs inside the executor itself, looks up secrets on demand, and applies to both ECS and Kubernetes deployments.
:::

Secrets are referenced using the standard `${SECRET_NAME}` syntax — no changes needed to existing configurations. The executor automatically prepends a configurable prefix (default: `datahub-`) when looking up secrets. For example, `${SNOWFLAKE_PASSWORD}` resolves to a secret named `datahub-SNOWFLAKE_PASSWORD` in your cloud provider. You can override this prefix using `DATAHUB_EXECUTOR_AWS_SM_PREFIX` (for AWS) or `DATAHUB_EXECUTOR_GCP_SM_PREFIX` (for GCP) — for example, setting it to `myapp-` would resolve `${SNOWFLAKE_PASSWORD}` to `myapp-SNOWFLAKE_PASSWORD` instead.

### Naming Rules for Secrets and Prefixes

The full secret name looked up in your cloud provider is `<prefix><variable-name>`. Each part has its own rules:

**Variable name** (the `<variable-name>` part inside `${...}` in your recipe)

The recipe parser extracts variables using the regex `\${(\w+)}`, where `\w` matches only `[A-Za-z0-9_]`. This means:

- ✅ Allowed: ASCII letters, digits, and underscores (e.g., `${SNOWFLAKE_PASSWORD}`, `${db_user_1}`)
- ❌ Not allowed: hyphens, dots, slashes, `@`, `+`, `=`, or any other special character

**Use `UPPER_SNAKE_CASE` or `lower_snake_case`** for variable names.

For full details on recipe variable syntax (including bash-style defaults), see [Secret Resolution in Recipes](../../secret-resolution.md).

**Prefix** (`DATAHUB_EXECUTOR_AWS_SM_PREFIX` / `DATAHUB_EXECUTOR_GCP_SM_PREFIX`)

The prefix must match `^[A-Za-z0-9_-]*$` — letters, digits, underscores, and hyphens. This is the intersection of AWS Secrets Manager and GCP Secret Manager naming rules and is enforced at startup; an invalid prefix causes the executor to fail with a configuration error. A non-empty prefix is recommended so the executor's IAM permissions can be scoped to a name pattern (see the IAM examples below).

**Combined cloud secret name** (`<prefix><variable-name>`)

**Examples**

| Recipe reference        | Prefix     | Cloud secret name            | Result                    |
| ----------------------- | ---------- | ---------------------------- | ------------------------- |
| `${SNOWFLAKE_PASSWORD}` | `datahub-` | `datahub-SNOWFLAKE_PASSWORD` | ✅ Resolved               |
| `${db_user_1}`          | `prod_`    | `prod_db_user_1`             | ✅ Resolved               |
| `${SNOWFLAKE_PASSWORD}` | _(empty)_  | `SNOWFLAKE_PASSWORD`         | ✅ Resolved               |
| `${snowflake-password}` | `datahub-` | _(never extracted)_          | ❌ Literal passed through |
| `${snowflake.password}` | `datahub-` | _(never extracted)_          | ❌ Literal passed through |

### AWS Secrets Manager

#### 1. Create your secrets

Store each credential as a plain string value:

```bash
aws secretsmanager create-secret --region us-west-2 \
  --name "datahub-SNOWFLAKE_PASSWORD" \
  --secret-string "my-secret-value"
```

#### 2. Grant the executor IAM permissions

The pod running the executor needs the following IAM permissions. Attach this policy to the pod's IAM role ([IRSA](https://docs.aws.amazon.com/eks/latest/userguide/iam-roles-for-service-accounts.html) on EKS, or [Task Role](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-iam-roles.html) on ECS):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowBatchGetSecretValueApi",
      "Effect": "Allow",
      "Action": "secretsmanager:BatchGetSecretValue",
      "Resource": "*"
    },
    {
      "Sid": "AllowPrefixedSecretsRead",
      "Effect": "Allow",
      "Action": "secretsmanager:GetSecretValue",
      "Resource": "arn:aws:secretsmanager:<region>:<account-id>:secret:datahub-*"
    }
  ]
}
```

If you use a custom prefix, update the `Resource` pattern in the `AllowPrefixedSecretsRead` statement to match (e.g., `myapp-*` instead of `datahub-*`).

#### 3. Enable on the executor

Set these environment variables on the executor:

| Variable                            | Required | Default    | Description                                  |
| ----------------------------------- | -------- | ---------- | -------------------------------------------- |
| `DATAHUB_EXECUTOR_AWS_SM_ENABLED`   | Yes      | `false`    | Set to `true` to enable                      |
| `DATAHUB_EXECUTOR_AWS_SM_REGION`    | Yes      | —          | AWS region (e.g., `us-west-2`)               |
| `DATAHUB_EXECUTOR_AWS_SM_PREFIX`    | No       | `datahub-` | Prefix prepended to secret names             |
| `DATAHUB_EXECUTOR_SECRET_CACHE_TTL` | No       | `21600`    | Cache duration in seconds (default: 6 hours) |

**Helm example:**

```yaml
extraEnvs:
  - name: DATAHUB_EXECUTOR_AWS_SM_ENABLED
    value: "true"
  - name: DATAHUB_EXECUTOR_AWS_SM_REGION
    value: "us-west-2"
```

For IRSA, annotate the service account:

```yaml
serviceAccount:
  annotations:
    eks.amazonaws.com/role-arn: "arn:aws:iam::<account-id>:role/<executor-role>"
```

### GCP Secret Manager

#### 1. Create your secrets

```bash
echo -n "my-secret-value" | gcloud secrets create "datahub-SNOWFLAKE_PASSWORD" \
  --project="<project-id>" --data-file=-
```

#### 2. Grant the executor access to secrets

Grant the **Secret Manager Secret Accessor** role (`roles/secretmanager.secretAccessor`) to the executor's GCP service account. On GKE, use [Workload Identity](https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity) to bind a Kubernetes service account to a GCP service account.

The following command grants access to all secrets with the `datahub-` prefix. Update the prefix if you configured a custom one:

```bash
gcloud projects add-iam-policy-binding "<project-id>" \
  --member="serviceAccount:<sa>@<project-id>.iam.gserviceaccount.com" \
  --role="roles/secretmanager.secretAccessor" \
  --condition='expression=resource.name.startsWith("projects/<project-id>/secrets/datahub-"),title=DataHub executor secrets'
```

#### 3. Enable on the executor

| Variable                             | Required | Default    | Description                                  |
| ------------------------------------ | -------- | ---------- | -------------------------------------------- |
| `DATAHUB_EXECUTOR_GCP_SM_ENABLED`    | Yes      | `false`    | Set to `true` to enable                      |
| `DATAHUB_EXECUTOR_GCP_SM_PROJECT_ID` | Yes      | —          | GCP project ID                               |
| `DATAHUB_EXECUTOR_GCP_SM_PREFIX`     | No       | `datahub-` | Prefix prepended to secret names             |
| `DATAHUB_EXECUTOR_SECRET_CACHE_TTL`  | No       | `21600`    | Cache duration in seconds (default: 6 hours) |

**Helm example:**

```yaml
extraEnvs:
  - name: DATAHUB_EXECUTOR_GCP_SM_ENABLED
    value: "true"
  - name: DATAHUB_EXECUTOR_GCP_SM_PROJECT_ID
    value: "my-gcp-project"

serviceAccount:
  annotations:
    iam.gke.io/gcp-service-account: "<sa>@<project-id>.iam.gserviceaccount.com"
```

## Secret security considerations

Security-conscious Remote Executor deployments should keep credentials **local to your environment** rather than in DataHub UI Secrets.

:::note Secure by default
DataHub ships with `SECRET_SERVICE_CALLER_GUARD_MODE=ENFORCE`. Browser sessions and user Personal Access Tokens **cannot** call `getSecretValues` or otherwise decrypt secrets through human-facing API paths. On DataHub Core, scheduled UI ingestion uses [**datahub-actions**](../../actions/actions/executor.md) with system client credentials for the same trusted-worker path. You only need to change this setting for a staged rollout (`AUDIT`) or break-glass incident response (`DISABLED`, administrator approval required).
:::

:::caution DataHub UI Secrets and Remote Executor
Secrets created in the DataHub UI are encrypted at rest in DataHub, but when a Remote Executor resolves `${SECRET_NAME}` against the **DataHub** secret backend, GMS decrypts the value and returns it in plaintext over the DataHub API (protected by TLS). The credential transits from DataHub Cloud back into your executor at runtime.

This is convenient for getting started, but weaker than local secret backends for deployments where credentials must not leave your environment boundary.
:::

### Recommended approach (local secrets)

For production Remote Executor pools, prefer:

- **Kubernetes Secrets** mounted at `/mnt/secrets/` — see [Configure Secret Mounting](#configure-secret-mounting-optional)
- **Runtime AWS Secrets Manager or GCP Secret Manager** — see [Using Cloud Secret Managers](#using-cloud-secret-managers)
- **ECS deploy-time secrets** via CloudFormation `SECRET_NAME=SECRET_ARN`
- **Environment variables** on the executor container

Use an **embedded executor** access token when configuring the worker — not a user-issued Personal Access Token.

### Discouraged approach (DataHub UI Secrets)

Avoid creating secrets in the DataHub UI **Secrets** tab for ingestion sources assigned to Remote Executor pools. If a UI secret shares a name with a locally mounted secret, the **DataHub backend takes precedence** — see [Secret Resolution](../../secret-resolution.md).

### Caller guard modes (override only when needed)

GMS enforces a caller guard on `SecretService` decryption. The default is **secure by default** — no configuration required for production:

| Value      | Behavior                                                                                                         |
| ---------- | ---------------------------------------------------------------------------------------------------------------- |
| `ENFORCE`  | Blocks `getSecretValues` for browser sessions, user PATs, and other non-embedded-executor callers (**default**). |
| `AUDIT`    | Allows decryption but logs a warning — use only for staged rollout before enforcing.                             |
| `DISABLED` | No enforcement — break-glass only; contact your DataHub administrator to enable on request.                      |

`ENFORCE` prevents humans and user PATs from fetching secret values via GraphQL, but **does not** block an **embedded executor** from resolving UI secrets. To avoid UI secrets entirely, do not create them and use local backends above.

See [Environment Variables](../../deploy/environment-vars.md) and [Breaking Changes](../../how/breaking-changes.md) for migration details.

## Advanced: Performance Settings and Task Weight-Based Queuing

Executors use a weight-based queuing system to manage resource allocation efficiently:

- **Default Behavior**: With 4 ingestion threads (default), each task gets a weight of 0.25, allowing up to 4 parallel tasks
- **Resource-Intensive Tasks**: Tasks can be assigned a higher weight (up to 1.0) to limit parallelism
- **Queue Management**: If the total weight of running tasks exceeds 1.0, new tasks are queued until capacity becomes available
- **Priority Tasks**: Setting a weight of 1.0 ensures exclusive resource access - the task will run alone until completion

The following environment variables can be configured to manage memory-intensive ingestion tasks, prevent resource contention, and ensure stable execution of resource-demanding processes:

- `DATAHUB_EXECUTOR_INGESTION_MAX_WORKERS` (default: 4) - Maximum concurrent Ingestion tasks
- `DATAHUB_EXECUTOR_MONITORS_MAX_WORKERS` (default: 10) - Maximum concurrent Observe monitoring tasks
- `EXECUTOR_TASK_MEMORY_LIMIT` - Memory limit per task in kilobytes, configured per Ingestion Source under **Extra Environment Variables**. This setting helps prevent the executor's master process from being OOM-killed and protects against memory-leaking ingestion tasks. Example configuration:
  ```json
  { "EXECUTOR_TASK_MEMORY_LIMIT": "128000000" }
  ```
- `EXECUTOR_TASK_WEIGHT` - Task weight for resource allocation, configured per Ingestion Source under **Extra Environment Variables**. By default, each task is assigned a weight of 1/MAX_THREADS (e.g., 0.25 with 4 threads). The total weight of concurrent tasks cannot exceed 1.0. Example configuration for a resource-intensive task:
  ```json
  { "EXECUTOR_TASK_WEIGHT": "1.0" }
  ```

## Troubleshooting

### Common Issues

1. **Connection Failed**

   - Verify network connectivity
   - Check DataHub URL configuration
   - Validate Executor Pool ID
   - Validate access token

2. **Secret Access Failed**

   - Confirm secret ARNs/names
   - Check permissions
   - Verify secret format

3. **Container Failed to Start**
   - Check resource limits
   - Verify registry access
   - Review container logs

### Frequently Asked Questions

**Do AWS Secrets Manager secrets wired in via CloudFormation automatically update in the executor?**

No. When using the [ECS CloudFormation deployment](#deploy-on-amazon-ecs), secrets passed via the `SECRET_NAME=SECRET_ARN` template parameter are wired into the executor container at deployment time. The ECS Task needs to be restarted when those secrets change.

**Do values resolved by the runtime Cloud Secret Manager integration automatically update in the executor?**

Yes, with a delay. When the executor uses the [runtime Cloud Secret Manager integration](#using-cloud-secret-managers) (AWS Secrets Manager or GCP Secret Manager), resolved values are cached in memory with a 6-hour TTL by default (configurable via `DATAHUB_EXECUTOR_SECRET_CACHE_TTL`). After you update a secret in AWS or GCP, the executor picks up the new value once the cache entry expires.

Each executor workflow (ingestion, assertions, monitor training) uses its own secret manager instance, so caches are not shared between them. They all follow the same TTL behavior, but each instance expires independently from when it first cached a given value.

To force an immediate refresh across all workflows, restart the executor.

**How can I verify successful deployment?**

For ECS deployments, check AWS Console:

1. Navigate to **ECS > Cluster > Stack Name > Services > Logs**
2. Look for the log line: `Starting datahub executor worker`

This indicates successful connection to DataHub Cloud.
