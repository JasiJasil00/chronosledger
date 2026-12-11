# ChronosLedger

Event-Driven Order Reconciliation & SLA Lakehouse on Microsoft Azure.

## Project Overview

ChronosLedger is an event-driven data engineering platform that ingests incremental e-commerce datasets, validates records, handles duplicates, reconciles delayed payments, tracks delivery SLAs and serves business analytics.

Developed for the NIT Calicut Cloud and Data Engineering Hackathon.

## Technology Stack

- Microsoft Azure for Students
- Azure Data Lake Storage Gen2
- Azure Event Grid
- Azure Service Bus and Dead-Letter Queue
- Azure Functions
- Azure Databricks
- PySpark
- Delta Lake
- Spark SQL
- Databricks SQL Warehouse
- Terraform
- Python
- Git and GitHub

The final processing architecture is subject to Azure Student subscription availability.

## 1. Required Accounts

All team members must have:

- A GitHub account.
- Access to the ChronosLedger repository.
- A Microsoft account with appropriate access to the shared Azure resources.

The team uses one shared Azure Student subscription and resource group. Do not share Microsoft account passwords.

## 2. Required Software

| Software | Version | Required by |
|---|---|---|
| Python | 3.11 | Everyone |
| Git | Latest stable | Everyone |
| VS Code | Latest stable | Everyone |
| Azure CLI | Latest stable | Everyone |
| Terraform | 1.x | Member 1 |
| Azure Functions Core Tools | v4 | Members 1 and 2 |
| Databricks CLI | Current version | Members using Databricks |
| pip | Compatible latest | Everyone |

## 3. Installation on Windows

Open PowerShell.

### Git

```powershell
winget install --id Git.Git -e
```

### Python

```powershell
winget install --id Python.Python.3.11 -e
```

### Visual Studio Code

```powershell
winget install --id Microsoft.VisualStudioCode -e
```

### Azure CLI

```powershell
winget install --id Microsoft.AzureCLI -e
```

### Terraform — Member 1

```powershell
winget install --id Hashicorp.Terraform -e
```

### Azure Functions Core Tools — Members 1 and 2

```powershell
winget install --id Microsoft.Azure.FunctionsCoreTools -e
```

Ensure Core Tools version 4 is installed.

### Databricks CLI

```powershell
winget install --id Databricks.DatabricksCLI -e
```

Restart PowerShell after installing the tools.

If a winget package is unavailable, use the official installation documentation linked below.

## 4. Installation on Ubuntu/Linux

### Git and system utilities

```bash
sudo apt update
sudo apt install -y git curl wget unzip gnupg lsb-release python3 python3-pip python3-venv
```

### Python 3.11

Check the installed version:

```bash
python3 --version
```

Install Python 3.11 if it is available in your distribution repositories:

```bash
sudo apt install -y python3.11 python3.11-venv
```

If unavailable, use a supported Python version manager such as pyenv.

Do not replace the operating system's default Python installation.

### VS Code

```bash
sudo snap install code --classic
```

Alternatively, download VS Code from:

https://code.visualstudio.com/

### Azure CLI

```bash
curl -fsSL https://aka.ms/InstallAzureCLIDeb | sudo bash
```

### Terraform — Member 1

```bash
wget -O- https://apt.releases.hashicorp.com/gpg \
  | sudo gpg --dearmor \
  -o /usr/share/keyrings/hashicorp-archive-keyring.gpg
```

```bash
echo "deb [signed-by=/usr/share/keyrings/hashicorp-archive-keyring.gpg] https://apt.releases.hashicorp.com $(lsb_release -cs) main" \
  | sudo tee /etc/apt/sources.list.d/hashicorp.list
```

```bash
sudo apt update
sudo apt install -y terraform
```

### Azure Functions Core Tools — Members 1 and 2

Follow Microsoft's distribution-specific installation instructions:

https://learn.microsoft.com/azure/azure-functions/functions-run-local

After configuring the Microsoft package repository:

```bash
sudo apt update
sudo apt install -y azure-functions-core-tools-4
```

### Databricks CLI

```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
```

## 5. Verify Installations

Run the applicable commands:

```bash
git --version
python --version
pip --version
code --version
az version
terraform version
func --version
databricks version
```

On Linux, use `python3` or `python3.11` if the `python` command is unavailable.

Terraform, Azure Functions Core Tools and Databricks CLI checks are only required for members using those tools.

## 6. Recommended VS Code Extensions

Install through the VS Code Extensions panel:

- Python — Microsoft
- Pylance — Microsoft
- Azure Resources — Microsoft
- Azure Functions — Microsoft
- HashiCorp Terraform
- Databricks — Databricks
- GitLens — optional

Alternatively:

```bash
code --install-extension ms-python.python
code --install-extension ms-python.vscode-pylance
code --install-extension ms-azuretools.vscode-azureresourcegroups
code --install-extension ms-azuretools.vscode-azurefunctions
code --install-extension hashicorp.terraform
code --install-extension databricks.databricks
```

## 7. Clone Repository

```bash
git clone https://github.com/OWNER/chronosledger.git
cd chronosledger
```

Replace OWNER with the repository owner's GitHub username.

Configure Git if not already configured:

```bash
git config --global user.name "Your Name"
git config --global user.email "Your GitHub Email"
```

## 8. Select Your Branch

Member 1:

```bash
git switch --track origin/feature/infrastructure
```

Member 2:

```bash
git switch --track origin/feature/ingestion
```

Member 3:

```bash
git switch --track origin/feature/silver
```

Member 4:

```bash
git switch --track origin/feature/gold
```

If the local branch already exists, use `git switch feature/BRANCH_NAME` instead.

## 9. Create Python Virtual Environment

### Windows PowerShell

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
```

### Ubuntu/Linux

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
```

Verify:

```bash
python --version
```

## 10. Python Dependencies

### Member 1 — Infrastructure

```bash
pip install azure-identity azure-mgmt-resource python-dotenv
```

Terraform is installed separately, not through pip.

### Member 2 — Ingestion and Orchestration

```bash
pip install pandas numpy azure-storage-blob azure-storage-file-datalake azure-identity azure-servicebus azure-functions databricks-sdk python-dotenv requests pytest
```

Suggested `producer/requirements.txt`:

```text
pandas
numpy
azure-storage-blob
azure-storage-file-datalake
azure-identity
python-dotenv
```

Suggested `orchestration/requirements.txt`:

```text
azure-functions
azure-identity
azure-servicebus
azure-storage-blob
databricks-sdk
requests
```

### Member 3 — Silver Processing

```bash
pip install pandas numpy pyarrow pytest python-dotenv
```

### Member 4 — Gold Processing and Analytics

```bash
pip install pandas numpy pytest databricks-sql-connector azure-identity
```

PySpark and Delta Lake are provided by the selected Databricks runtime.

Do not install arbitrary local PySpark or Delta Lake versions unless local Spark testing is explicitly required.

If local Spark testing becomes necessary, select compatible versions of Java, PySpark and Delta Lake based on the chosen Databricks runtime.

### Fallback Architecture Dependencies

Install only if the Azure-native Parquet fallback architecture is selected:

```bash
pip install pandas numpy pyarrow duckdb azure-storage-blob azure-storage-file-datalake azure-identity pytest
```

The Function deployment requirements must also include the dependencies used by the fallback processor.

### Installing from requirements files

```bash
pip install -r producer/requirements.txt
```

Or:

```bash
pip install -r orchestration/requirements.txt
```

Pin compatible package versions after successful testing.

## 11. Azure Login

Each authorized member should sign in using their own Microsoft account.

```bash
az login
```

List accessible subscriptions:

```bash
az account list --output table
```

Select the shared subscription:

```bash
az account set --subscription "SUBSCRIPTION_ID"
```

Verify:

```bash
az account show --output table
```

Member 1 must provide appropriate Azure permissions to the other members.

Do not share passwords, access tokens or storage account keys.

## 12. Databricks Authentication

Complete this step only after Member 1 provisions the Databricks workspace.

```bash
databricks auth login --host https://YOUR-DATABRICKS-WORKSPACE-URL
```

Verify authentication:

```bash
databricks current-user me
```

Each member must have appropriate workspace permissions.

Do not commit Databricks authentication credentials.

## 13. Environment Configuration

Copy the shared example configuration.

Windows:

```powershell
Copy-Item .env.example .env
```

Linux:

```bash
cp .env.example .env
```

Configure the actual resource values provided by Member 1.

```env
AZURE_SUBSCRIPTION_ID=
AZURE_TENANT_ID=
AZURE_RESOURCE_GROUP=chronosledger-rg
AZURE_REGION=

AZURE_STORAGE_ACCOUNT=
AZURE_STORAGE_CONTAINER=lakehouse

AZURE_SERVICE_BUS_NAMESPACE=
AZURE_SERVICE_BUS_QUEUE=bronze-events

DATABRICKS_HOST=
DATABRICKS_JOB_ID=
DATABRICKS_CATALOG=
DATABRICKS_SCHEMA=

PROCESSING_ENGINE=databricks
```

Never commit the actual `.env` file.

## 14. Dataset Setup

Member 2 is responsible for downloading the Olist dataset.

Dataset:

https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

Extract the following files into `data/raw/`:

```text
olist_orders_dataset.csv
olist_order_items_dataset.csv
olist_order_payments_dataset.csv
olist_customers_dataset.csv
```

Download manually through Kaggle to avoid unnecessary API setup.

Generate Batch 1 and Batch 2 using the batch generator once implemented.

Generated datasets will be stored in:

```text
data/generated/
```

Do not commit raw or generated datasets to GitHub.

## 15. Team Responsibilities

| Member | Branch | Responsibilities |
|---|---|---|
| Member 1 | feature/infrastructure | Azure infrastructure, Terraform, IAM, cost |
| Member 2 | feature/ingestion | Dataset, batch generator, uploader, orchestration |
| Member 3 | feature/silver | Validation, quarantine, deduplication, Silver |
| Member 4 | feature/gold | Reconciliation, KPIs, SQL serving, demo |

## 16. Git Workflow

Before starting development:

```bash
git fetch origin
git merge origin/main
```

After implementing a feature:

```bash
git status
git diff
git add YOUR_CHANGED_FILES
git commit -m "feat: describe your changes"
git push
```

Create a pull request into `main`.

Do not directly push unreviewed implementation changes to `main`.

## 17. Azure Student Cost Restrictions

- Use one shared resource group.
- Verify Azure credit balance.
- Verify compute quotas before deployment.
- Use low-cost compatible resource tiers.
- Configure Databricks auto-termination.
- Configure SQL Warehouse auto-stop.
- Avoid unnecessary premium services.
- Never upgrade to Pay-As-You-Go without explicit authorization.
- Delete unnecessary resources after evaluation.

## 18. Official Installation Documentation

- Git: https://git-scm.com/downloads
- Python: https://www.python.org/downloads/
- VS Code: https://code.visualstudio.com/
- Azure CLI: https://learn.microsoft.com/cli/azure/install-azure-cli
- Terraform: https://developer.hashicorp.com/terraform/install
- Azure Functions Core Tools: https://learn.microsoft.com/azure/azure-functions/functions-run-local
- Databricks CLI: https://learn.microsoft.com/azure/databricks/dev-tools/cli/install

## 19. Current Project Status

- [ ] GitHub repository initialized
- [ ] Development environments configured
- [ ] Azure subscription feasibility verified
- [ ] Infrastructure deployed
- [ ] Batch generator implemented
- [ ] Event-driven ingestion implemented
- [ ] Silver pipeline implemented
- [ ] Gold pipeline implemented
- [ ] Batch state transition verified
- [ ] Idempotency verified
- [ ] Quarantine and DLQ verified
- [ ] Partition pruning verified
- [ ] Live demo prepared

Only mark tasks complete after successful verification.
## Demo runbook (Azure)

| Script | What it does |
|---|---|
| `scripts/reset_lake.sh` | Empties bronze/silver/gold/quarantine/metadata and the Service Bus queue + DLQ. Infrastructure is untouched. |
| `scripts/demo.sh` | Reset, then Demos 1–5 on Azure with pauses; results in `evidence/run_<timestamp>/`, numbers in `summary.txt`. |
| `scripts/purge_queue.py` | Used by the reset; drains the queue and DLQ with your `az login` identity. |

Added packages (laptop side, `producer/requirements.txt`): `azure-servicebus==7.13.0`, `websocket-client==1.8.0` (Service Bus over port 443).
