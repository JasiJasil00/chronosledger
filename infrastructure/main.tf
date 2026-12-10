# =============================================================================
# ChronosLedger - core infrastructure (always deployed)
#
#   ADLS Gen2 lake (bronze/silver/gold/quarantine/metadata) + 30-day Bronze lifecycle
#   Event Grid system topic  --BlobCreated(bronze/*)-->  Service Bus queue (+ built-in DLQ)
#   Azure Function (Flex Consumption) with a user-assigned managed identity
#   Log Analytics + Application Insights + DLQ metric alert
#   Least-privilege RBAC for every identity
#
# Optional pieces (Databricks, Synapse) are at the bottom, toggled by variables.
# =============================================================================

data "azurerm_client_config" "current" {}

# Globally unique names need a random suffix (storage accounts, Function, Service Bus).
resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
  numeric = true
}

locals {
  suffix = random_string.suffix.result
  name   = "${var.project}-${local.suffix}" # e.g. chronos-x7k2p

  lake_account_name = "${var.project}lake${local.suffix}" # <= 19 chars
  func_account_name = "${var.project}func${local.suffix}"

  lake_containers = ["bronze", "silver", "gold", "quarantine", "metadata"]

  # Role-assignment scope for a single container (data-plane RBAC can be scoped this narrowly).
  container_scope = {
    for c in local.lake_containers :
    c => "${azurerm_storage_account.lake.id}/blobServices/default/containers/${c}"
  }

  # In the fallback architecture the Function itself writes Silver/Gold/Quarantine.
  function_writes_lake = var.processing_engine == "functions"

  # Humans who get data-plane access: whoever runs Terraform + listed teammates.
  humans = toset(concat([data.azurerm_client_config.current.object_id], var.team_member_object_ids))

  servicebus_fqdn = "${azurerm_servicebus_namespace.main.name}.servicebus.windows.net"
}

# -----------------------------------------------------------------------------
# Resource group (one shared RG = one place to see cost and one command to clean up)
# -----------------------------------------------------------------------------
resource "azurerm_resource_group" "main" {
  name     = var.resource_group_name
  location = var.location
  tags     = var.tags
}

# -----------------------------------------------------------------------------
# Data lake: ADLS Gen2 (StorageV2 + hierarchical namespace), Standard LRS
# -----------------------------------------------------------------------------
resource "azurerm_storage_account" "lake" {
  name                     = local.lake_account_name
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_kind             = "StorageV2"
  account_tier             = "Standard"
  account_replication_type = "LRS"
  access_tier              = "Hot"
  is_hns_enabled           = true # ADLS Gen2: real directories, atomic renames, abfss:// for Spark

  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  default_to_oauth_authentication = true # portal uses Entra ID, not account keys

  # No application uses the account key: every component authenticates with
  # Entra ID + RBAC. Keys stay enabled only because the azurerm provider's own
  # storage data-plane reads use them. Production: disable keys.

  tags = var.tags
}

resource "azurerm_storage_container" "lake" {
  for_each              = toset(local.lake_containers)
  name                  = each.key
  storage_account_id    = azurerm_storage_account.lake.id # control-plane creation (no data-plane auth needed)
  container_access_type = "private"
}

# Bronze is raw, replayable input: expire it after 30 days (mandatory requirement).
resource "azurerm_storage_management_policy" "lake" {
  storage_account_id = azurerm_storage_account.lake.id

  rule {
    name    = "bronze-expire-after-${var.bronze_retention_days}-days"
    enabled = true

    filters {
      prefix_match = ["bronze/"] # container name = first path segment
      blob_types   = ["blockBlob"]
    }

    actions {
      base_blob {
        delete_after_days_since_modification_greater_than = var.bronze_retention_days
      }
    }
  }
}

# -----------------------------------------------------------------------------
# Function host storage (separate, tiny, flat namespace)
# The Functions runtime keeps leases/checkpoints/deployment packages here.
# Kept apart from the lake so runtime clutter never mixes with business data.
# -----------------------------------------------------------------------------
resource "azurerm_storage_account" "func" {
  name                            = local.func_account_name
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  tags                            = var.tags
}

resource "azurerm_storage_container" "func_deploy" {
  name                  = "app-package"
  storage_account_id    = azurerm_storage_account.func.id
  container_access_type = "private"
}

# -----------------------------------------------------------------------------
# Identity for the Function (user-assigned => exists before the app, so its
# role assignments are in place before the first message arrives)
# -----------------------------------------------------------------------------
resource "azurerm_user_assigned_identity" "func" {
  name                = "id-${local.name}-func"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = var.tags
}

# -----------------------------------------------------------------------------
# Service Bus: durable queue between Event Grid and the Function
# Basic tier = cheapest tier that has queues + a dead-letter sub-queue.
# -----------------------------------------------------------------------------
resource "azurerm_servicebus_namespace" "main" {
  name                = "sb-${local.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "Basic"
  minimum_tls_version = "1.2"
  local_auth_enabled  = false # no SAS keys/connection strings at all: Entra ID only
  tags                = var.tags
}

resource "azurerm_servicebus_queue" "ingest" {
  name         = "bronze-events"
  namespace_id = azurerm_servicebus_namespace.main.id

  max_delivery_count                   = var.servicebus_max_delivery_count # then -> bronze-events/$DeadLetterQueue
  lock_duration                        = var.servicebus_lock_duration
  default_message_ttl                  = "P1D"
  dead_lettering_on_message_expiration = true
  max_size_in_megabytes                = 1024
}

# -----------------------------------------------------------------------------
# Event Grid: storage system topic -> Service Bus queue
# -----------------------------------------------------------------------------
resource "azurerm_eventgrid_system_topic" "lake" {
  name                = "egst-${local.name}-lake"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location # must equal the storage account region
  source_resource_id  = azurerm_storage_account.lake.id
  topic_type          = "Microsoft.Storage.StorageAccounts"
  tags                = var.tags

  identity {
    type = "SystemAssigned" # used to deliver into Service Bus without SAS keys
  }
}

resource "azurerm_role_assignment" "eventgrid_sb_sender" {
  scope                = azurerm_servicebus_queue.ingest.id
  role_definition_name = "Azure Service Bus Data Sender"
  principal_id         = azurerm_eventgrid_system_topic.lake.identity[0].principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_eventgrid_system_topic_event_subscription" "bronze_to_queue" {
  name                          = "bronze-blob-created"
  system_topic                  = azurerm_eventgrid_system_topic.lake.name
  resource_group_name           = azurerm_resource_group.main.name
  service_bus_queue_endpoint_id = azurerm_servicebus_queue.ingest.id
  event_delivery_schema         = "EventGridSchema"
  included_event_types          = ["Microsoft.Storage.BlobCreated"]

  delivery_identity {
    type = "SystemAssigned"
  }

  subject_filter {
    subject_begins_with = "/blobServices/default/containers/bronze/blobs/"
  }

  advanced_filter {
    # Only "file fully committed" operations. On an HNS account a DFS upload
    # emits CreateFile (0 bytes) and then FlushWithClose; we drop CreateFile.
    string_in {
      key    = "data.api"
      values = ["PutBlob", "PutBlockList", "FlushWithClose", "CopyBlob"]
    }
    # Data files and manifests only (ignores _SUCCESS markers, temp files, etc.)
    string_ends_with {
      key    = "subject"
      values = [".csv", ".json"]
    }
  }

  retry_policy {
    max_delivery_attempts = 10
    event_time_to_live    = 60 # minutes
  }

  depends_on = [azurerm_role_assignment.eventgrid_sb_sender]
}

# -----------------------------------------------------------------------------
# Monitoring (minimal retention + daily cap as a cost guard-rail)
# -----------------------------------------------------------------------------
resource "azurerm_log_analytics_workspace" "main" {
  name                = "log-${local.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "PerGB2018"
  retention_in_days   = var.log_retention_days
  daily_quota_gb      = 0.5
  tags                = var.tags
}

resource "azurerm_application_insights" "main" {
  name                = "appi-${local.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  workspace_id        = azurerm_log_analytics_workspace.main.id
  application_type    = "other"
  tags                = var.tags
}

# Fires (visible in Portal -> Monitor -> Alerts) whenever a message is dead-lettered.
resource "azurerm_monitor_metric_alert" "dlq" {
  name                = "alert-${local.name}-dlq"
  resource_group_name = azurerm_resource_group.main.name
  scopes              = [azurerm_servicebus_namespace.main.id]
  description         = "A message in bronze-events was dead-lettered (unprocessable file or repeated failure)."
  severity            = 2
  frequency           = "PT1M"
  window_size         = "PT5M"
  tags                = var.tags

  criteria {
    metric_namespace = "Microsoft.ServiceBus/namespaces"
    metric_name      = "DeadletteredMessages"
    aggregation      = "Maximum"
    operator         = "GreaterThan"
    threshold        = 0

    dimension {
      name     = "EntityName"
      operator = "Include"
      values   = [azurerm_servicebus_queue.ingest.name]
    }
  }
}

# -----------------------------------------------------------------------------
# Azure Function (orchestrator; also the processor in the fallback architecture)
# -----------------------------------------------------------------------------
locals {
  function_app_settings = merge(
    {
      PROCESSING_ENGINE     = var.processing_engine
      AZURE_CLIENT_ID       = azurerm_user_assigned_identity.func.client_id # DefaultAzureCredential picks the UAMI
      LAKE_ACCOUNT_NAME     = azurerm_storage_account.lake.name
      LAKE_DFS_ENDPOINT     = azurerm_storage_account.lake.primary_dfs_endpoint
      LAKE_BLOB_ENDPOINT    = azurerm_storage_account.lake.primary_blob_endpoint
      SERVICEBUS_QUEUE_NAME = azurerm_servicebus_queue.ingest.name

      # Identity-based Service Bus trigger connection named "ServiceBusConnection"
      # (in code: connection="ServiceBusConnection"). No connection string exists.
      ServiceBusConnection__fullyQualifiedNamespace = local.servicebus_fqdn
      ServiceBusConnection__credential              = "managedidentity"
      ServiceBusConnection__clientId                = azurerm_user_assigned_identity.func.client_id
    },
    # Databricks: the Function gets an Entra token for the Azure Databricks resource
    # with its managed identity (azure-identity ManagedIdentityCredential(client_id=AZURE_CLIENT_ID)
    # .get_token(f"{DATABRICKS_AAD_RESOURCE}/.default")) and calls the Jobs API with it.
    # The identity must ALSO be added as a service principal inside the workspace
    # (Settings > Identity and access > Service principals).
    {
      for kv in flatten([
        for u in azurerm_databricks_workspace.main[*].workspace_url : [
          { k = "DATABRICKS_HOST", v = "https://${u}" },
          { k = "DATABRICKS_AAD_RESOURCE", v = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d" }, # well-known Azure Databricks app ID
        ]
      ]) : kv.k => kv.v
    },
    var.extra_function_app_settings,
  )
}

resource "azurerm_service_plan" "func" {
  name                = "asp-${local.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  os_type             = "Linux"
  sku_name            = var.function_plan == "flex" ? "FC1" : "Y1"
  tags                = var.tags
}

resource "azurerm_function_app_flex_consumption" "main" {
  count               = var.function_plan == "flex" ? 1 : 0
  name                = "func-${local.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  service_plan_id     = azurerm_service_plan.func.id

  runtime_name           = "python"
  runtime_version        = var.python_version
  instance_memory_in_mb  = var.function_instance_memory_mb
  maximum_instance_count = var.function_maximum_instance_count

  # Host/deployment storage for the Functions runtime itself. The key is
  # injected by Terraform at deploy time and never written to the repo.
  # (Managed identity here hits azurerm provider issue #29149.)
  storage_container_type      = "blobContainer"
  storage_container_endpoint  = "${azurerm_storage_account.func.primary_blob_endpoint}${azurerm_storage_container.func_deploy.name}"
  storage_authentication_type = "StorageAccountConnectionString"
  storage_access_key          = azurerm_storage_account.func.primary_access_key

  https_only                                     = true
  webdeploy_publish_basic_authentication_enabled = false # deploy with Entra ID, not publish profiles

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.func.id]
  }

  site_config {
    application_insights_connection_string = azurerm_application_insights.main.connection_string
    minimum_tls_version                    = "1.2"
  }

  app_settings = local.function_app_settings
  tags         = var.tags

  depends_on = [
    azurerm_role_assignment.func_sb_receiver,
    azurerm_role_assignment.func_lake,
  ]
}

# Fallback only: legacy Linux Consumption (Y1) if Flex is not offered in your region.
resource "azurerm_linux_function_app" "legacy" {
  count                      = var.function_plan == "consumption" ? 1 : 0
  name                       = "func-${local.name}"
  resource_group_name        = azurerm_resource_group.main.name
  location                   = azurerm_resource_group.main.location
  service_plan_id            = azurerm_service_plan.func.id
  storage_account_name       = azurerm_storage_account.func.name
  storage_account_access_key = azurerm_storage_account.func.primary_access_key
  https_only                 = true

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.func.id]
  }

  site_config {
    application_insights_connection_string = azurerm_application_insights.main.connection_string
    ftps_state                             = "Disabled"
    minimum_tls_version                    = "1.2"

    application_stack {
      python_version = var.python_version
    }
  }

  app_settings = local.function_app_settings
  tags         = var.tags

  depends_on = [
    azurerm_role_assignment.func_sb_receiver,
    azurerm_role_assignment.func_lake,
  ]
}

locals {
  function_app_id       = one(concat(azurerm_function_app_flex_consumption.main[*].id, azurerm_linux_function_app.legacy[*].id))
  function_app_name     = one(concat(azurerm_function_app_flex_consumption.main[*].name, azurerm_linux_function_app.legacy[*].name))
  function_app_hostname = one(concat(azurerm_function_app_flex_consumption.main[*].default_hostname, azurerm_linux_function_app.legacy[*].default_hostname))
}

# =============================================================================
# RBAC - least privilege. Control plane = managing resources (ARM).
# Data plane = reading/writing blobs and messages. Every role below is data plane
# and scoped to a single container or queue, except the RG Reader for humans.
# =============================================================================

# --- Function identity -------------------------------------------------------
resource "azurerm_role_assignment" "func_sb_receiver" {
  scope                = azurerm_servicebus_queue.ingest.id
  role_definition_name = "Azure Service Bus Data Receiver" # receive/complete/abandon/dead-letter
  principal_id         = azurerm_user_assigned_identity.func.principal_id
  principal_type       = "ServicePrincipal"
}

locals {
  # container => role for the Function identity
  func_lake_roles = merge(
    {
      bronze   = "Storage Blob Data Reader"      # read uploaded CSVs + manifest, never modify raw data
      metadata = "Storage Blob Data Contributor" # batch status, locks, affected-order IDs, metrics
    },
    {
      for c in (local.function_writes_lake ? ["silver", "gold", "quarantine"] : []) :
      c => "Storage Blob Data Contributor"
    }
  )
}

resource "azurerm_role_assignment" "func_lake" {
  for_each             = local.func_lake_roles
  scope                = local.container_scope[each.key]
  role_definition_name = each.value
  principal_id         = azurerm_user_assigned_identity.func.principal_id
  principal_type       = "ServicePrincipal"
  depends_on           = [azurerm_storage_container.lake]
}

# --- Humans (team members) ---------------------------------------------------
locals {
  human_lake_roles = {
    bronze     = "Storage Blob Data Contributor" # uploader.py (batches, replay, malformed test)
    metadata   = "Storage Blob Data Contributor" # inspect/repair batch status during the demo
    silver     = "Storage Blob Data Reader"      # curated layers are written ONLY by pipeline identities
    gold       = "Storage Blob Data Reader"
    quarantine = "Storage Blob Data Reader"
  }

  human_lake_pairs = {
    for pair in setproduct(tolist(local.humans), keys(local.human_lake_roles)) :
    "${pair[0]}|${pair[1]}" => { principal = pair[0], container = pair[1], role = local.human_lake_roles[pair[1]] }
  }

  human_sb_pairs = {
    for pair in setproduct(tolist(local.humans), ["Azure Service Bus Data Sender", "Azure Service Bus Data Receiver"]) :
    "${pair[0]}|${pair[1]}" => { principal = pair[0], role = pair[1] }
  }
}

resource "azurerm_role_assignment" "human_lake" {
  for_each             = local.human_lake_pairs
  scope                = local.container_scope[each.value.container]
  role_definition_name = each.value.role
  principal_id         = each.value.principal
  depends_on           = [azurerm_storage_container.lake]
}

# Send = inject a poison message for the DLQ demo; Receive = peek the DLQ in Service Bus Explorer.
resource "azurerm_role_assignment" "human_sb" {
  for_each             = local.human_sb_pairs
  scope                = azurerm_servicebus_queue.ingest.id
  role_definition_name = each.value.role
  principal_id         = each.value.principal
}

# Teammates can SEE resources, metrics and logs in the portal but not change them.
resource "azurerm_role_assignment" "team_rg_reader" {
  for_each             = toset(var.team_member_object_ids)
  scope                = azurerm_resource_group.main.id
  role_definition_name = "Reader"
  principal_id         = each.key
}

# Member 2 deploys function code (control plane on that one app only).
resource "azurerm_role_assignment" "function_deployers" {
  for_each             = toset(var.function_deployer_object_ids)
  scope                = local.function_app_id
  role_definition_name = "Website Contributor"
  principal_id         = each.key
}

# =============================================================================
# OPTIONAL - Azure Databricks (primary architecture), enable_databricks = true
#
# Creating the workspace costs nothing by itself; compute is billed only while a
# cluster / SQL warehouse runs. A successful workspace deployment does NOT prove
# compute can start on a student quota - test a single-node cluster immediately.
# =============================================================================

# Managed identity that Unity Catalog uses to reach the lake
# (Databricks: Catalog -> External data -> Credentials -> "Azure Managed Identity").
resource "azurerm_databricks_access_connector" "main" {
  count               = var.enable_databricks ? 1 : 0
  name                = "dbac-${local.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = var.tags

  identity {
    type = "SystemAssigned"
  }
}

resource "azurerm_databricks_workspace" "main" {
  count                         = var.enable_databricks ? 1 : 0
  name                          = "dbw-${local.name}"
  resource_group_name           = azurerm_resource_group.main.name
  location                      = azurerm_resource_group.main.location
  sku                           = var.databricks_sku
  managed_resource_group_name   = "${var.resource_group_name}-dbw-managed" # Databricks-owned; deleted with the workspace
  public_network_access_enabled = true
  tags                          = var.tags

  custom_parameters {
    no_public_ip = var.databricks_no_public_ip
  }
}

locals {
  dbx_lake_roles_all = {
    bronze     = "Storage Blob Data Reader" # create the bronze external location as READ ONLY
    silver     = "Storage Blob Data Contributor"
    gold       = "Storage Blob Data Contributor"
    quarantine = "Storage Blob Data Contributor"
    metadata   = "Storage Blob Data Contributor"
  }
  dbx_lake_roles = { for k, v in local.dbx_lake_roles_all : k => v if var.enable_databricks }
}

resource "azurerm_role_assignment" "dbx_lake" {
  for_each             = local.dbx_lake_roles
  scope                = local.container_scope[each.key]
  role_definition_name = each.value
  principal_id         = azurerm_databricks_access_connector.main[0].identity[0].principal_id
  principal_type       = "ServicePrincipal"
  depends_on           = [azurerm_storage_container.lake]
}

# =============================================================================
# OPTIONAL - Azure Synapse serverless SQL (cloud SQL serving), enable_synapse = true
#
# Use when no Databricks SQL warehouse can start on the student quota.
# The workspace and its built-in serverless SQL pool have no hourly charge;
# queries are billed per data processed (small for this dataset), and Synapse
# reports "data processed" per query - our partition-pruning evidence.
# =============================================================================

# Synapse requires a default ADLS Gen2 filesystem for its own metadata.
resource "azurerm_storage_container" "synapse" {
  count                 = var.enable_synapse ? 1 : 0
  name                  = "synapse"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# SQL admin login is mandatory at creation unless Entra-only auth is configured
# with an Entra admin. We never use it (we log in with Entra ID); the generated
# password exists only in local Terraform state, never in the repo.
resource "random_password" "synapse_sql_admin" {
  count            = var.enable_synapse ? 1 : 0
  length           = 24
  special          = true
  override_special = "!#%*-_=+"
  min_lower        = 2
  min_upper        = 2
  min_numeric      = 2
  min_special      = 2
}

resource "azurerm_synapse_workspace" "main" {
  count                                = var.enable_synapse ? 1 : 0
  name                                 = "syn-${local.name}"
  resource_group_name                  = azurerm_resource_group.main.name
  location                             = coalesce(var.synapse_location, azurerm_resource_group.main.location)
  storage_data_lake_gen2_filesystem_id = "${azurerm_storage_account.lake.primary_dfs_endpoint}${azurerm_storage_container.synapse[0].name}"
  sql_administrator_login              = "chronosadmin"
  sql_administrator_login_password     = random_password.synapse_sql_admin[0].result
  managed_resource_group_name          = "${var.resource_group_name}-syn-managed"
  public_network_access_enabled        = true
  tags                                 = var.tags

  identity {
    type = "SystemAssigned"
  }
}

# Synapse Studio from a browser needs the client's public IP allowed.
resource "azurerm_synapse_firewall_rule" "clients" {
  for_each             = var.enable_synapse ? toset(var.synapse_client_ip_addresses) : toset([])
  name                 = "client-${replace(each.key, ".", "-")}"
  synapse_workspace_id = azurerm_synapse_workspace.main[0].id
  start_ip_address     = each.key
  end_ip_address       = each.key
}

locals {
  synapse_lake_roles_all = {
    synapse = "Storage Blob Data Contributor" # its own default filesystem
    silver  = "Storage Blob Data Reader"      # serverless SQL reads curated data only
    gold    = "Storage Blob Data Reader"
  }
  synapse_lake_roles = { for k, v in local.synapse_lake_roles_all : k => v if var.enable_synapse }
}

resource "azurerm_role_assignment" "synapse_lake" {
  for_each = local.synapse_lake_roles
  scope = merge(local.container_scope, {
    synapse = "${azurerm_storage_account.lake.id}/blobServices/default/containers/synapse"
  })[each.key]
  role_definition_name = each.value
  principal_id         = azurerm_synapse_workspace.main[0].identity[0].principal_id
  principal_type       = "ServicePrincipal"
  depends_on           = [azurerm_storage_container.lake, azurerm_storage_container.synapse]
}

# =============================================================================
# Lake access logs -> Log Analytics (table StorageBlobLogs)
# Azure-side evidence of exactly which files and how many bytes each query read
# (partition-pruning proof), and of every Bronze upload (ingestion audit trail).
# =============================================================================
resource "azurerm_monitor_diagnostic_setting" "lake_blob_logs" {
  name                       = "lake-blob-logs"
  target_resource_id         = "${azurerm_storage_account.lake.id}/blobServices/default"
  log_analytics_workspace_id = azurerm_log_analytics_workspace.main.id

  enabled_log {
    category = "StorageRead"
  }

  enabled_log {
    category = "StorageWrite"
  }
}
