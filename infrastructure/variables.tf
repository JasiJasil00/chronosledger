# -----------------------------------------------------------------------------
# Core
# -----------------------------------------------------------------------------
variable "subscription_id" {
  description = "Azure for Students subscription ID (az account show --query id -o tsv)."
  type        = string
}

variable "location" {
  description = "Region chosen from the feasibility report. Must be allowed by the student policy and support Flex Consumption (or set function_plan = \"consumption\")."
  type        = string
  default     = "centralindia"
}

variable "project" {
  description = "Short lowercase project prefix used in resource names."
  type        = string
  default     = "chronos"

  validation {
    condition     = can(regex("^[a-z0-9]{3,10}$", var.project))
    error_message = "project must be 3-10 lowercase letters/digits (storage account names are strict)."
  }
}

variable "resource_group_name" {
  description = "The single shared resource group for every ChronosLedger resource."
  type        = string
  default     = "chronosledger-rg"
}

variable "tags" {
  description = "Tags on every resource (helps cost analysis and cleanup)."
  type        = map(string)
  default = {
    project = "chronosledger"
    owner   = "nitc-hackathon-team"
    env     = "hackathon"
  }
}

# -----------------------------------------------------------------------------
# Architecture switches (decided at minute ~20 from the feasibility gate)
# -----------------------------------------------------------------------------
variable "processing_engine" {
  description = "\"databricks\" = Databricks does Bronze->Silver->Gold (Function only orchestrates). \"functions\" = fallback, the Function itself processes with Pandas/PyArrow and therefore needs write access to silver/gold/quarantine."
  type        = string
  default     = "databricks"

  validation {
    condition     = contains(["databricks", "functions"], var.processing_engine)
    error_message = "processing_engine must be \"databricks\" or \"functions\"."
  }
}

variable "enable_databricks" {
  description = "Create the Azure Databricks workspace + Access Connector (managed identity for Unity Catalog storage access)."
  type        = bool
  default     = true
}

variable "databricks_sku" {
  description = "premium is required for Unity Catalog, access connectors and SQL warehouses. \"trial\" = Premium with 14 days of free DBUs if your subscription is eligible (VM cost still applies)."
  type        = string
  default     = "premium"

  validation {
    condition     = contains(["premium", "trial"], var.databricks_sku)
    error_message = "Use premium or trial (standard has no Unity Catalog / SQL warehouses)."
  }
}

variable "databricks_no_public_ip" {
  description = "Secure Cluster Connectivity. true on the default managed VNet makes Azure create a NAT gateway that bills every hour even when no cluster runs. false = cluster nodes get a public IP (inbound still blocked by the managed NSG). Kept false for the student budget; production = true with VNet injection."
  type        = bool
  default     = false
}

variable "enable_synapse" {
  description = "Create a Synapse workspace for its serverless SQL pool (cloud SQL serving + bytes-processed metrics). Needed when no Databricks SQL warehouse can start."
  type        = bool
  default     = false
}

variable "synapse_client_ip_addresses" {
  description = "Public IPs (yours/teammates', from `curl -s ifconfig.me`) allowed through the Synapse firewall for Synapse Studio. Empty = nobody can connect."
  type        = list(string)
  default     = []
}

# -----------------------------------------------------------------------------
# Azure Functions (event orchestration)
# -----------------------------------------------------------------------------
variable "function_plan" {
  description = "\"flex\" = Flex Consumption (Microsoft's recommended serverless plan). \"consumption\" = legacy Linux Consumption (Y1); still creatable via IaC but retiring 30 Sep 2028. Use only if Flex is not offered in your allowed region."
  type        = string
  default     = "flex"

  validation {
    condition     = contains(["flex", "consumption"], var.function_plan)
    error_message = "function_plan must be \"flex\" or \"consumption\"."
  }
}

variable "python_version" {
  description = "Python runtime for the Function App."
  type        = string
  default     = "3.11"
}

variable "function_instance_memory_mb" {
  description = "Flex Consumption instance size: 512, 2048 or 4096 MB. 2048 is enough for the Olist dataset in the fallback (Pandas) path."
  type        = number
  default     = 2048

  validation {
    condition     = contains([512, 2048, 4096], var.function_instance_memory_mb)
    error_message = "Flex Consumption supports 512, 2048 or 4096 MB."
  }
}

variable "function_maximum_instance_count" {
  description = "Upper bound on Flex instances (cost guard-rail). Serial batch processing is enforced in code (lease on a batch lock blob + maxConcurrentCalls=1), not by this number."
  type        = number
  default     = 40
}

variable "extra_function_app_settings" {
  description = "Non-secret settings Member 2 needs later (e.g. DATABRICKS_JOB_ID). Put them here instead of the portal so Terraform does not wipe them on the next apply."
  type        = map(string)
  default     = {}
}

# -----------------------------------------------------------------------------
# Messaging
# -----------------------------------------------------------------------------
variable "servicebus_max_delivery_count" {
  description = "Deliveries before a message is moved to the dead-letter queue. Small so the DLQ demo finishes in seconds, >1 so transient failures still get retried."
  type        = number
  default     = 3
}

variable "servicebus_lock_duration" {
  description = "Peek-lock duration (ISO 8601, max PT5M). The Functions host renews the lock while the function runs."
  type        = string
  default     = "PT5M"
}

# -----------------------------------------------------------------------------
# Storage
# -----------------------------------------------------------------------------
variable "bronze_retention_days" {
  description = "Lifecycle rule: delete Bronze blobs this many days after last modification."
  type        = number
  default     = 30
}

# -----------------------------------------------------------------------------
# People (data-plane access)
# -----------------------------------------------------------------------------
variable "team_member_object_ids" {
  description = "Entra object IDs of the other three members (az ad user show --id <email> --query id -o tsv). The person running Terraform is added automatically."
  type        = list(string)
  default     = []
}

variable "function_deployer_object_ids" {
  description = "Object IDs allowed to deploy code to the Function App (Website Contributor on that app only) - normally Member 2."
  type        = list(string)
  default     = []
}

variable "log_retention_days" {
  description = "Log Analytics retention (30 is the minimum for PerGB2018 and is included in the price)."
  type        = number
  default     = 30
}

variable "synapse_location" {
  description = "Region for the Synapse workspace when the main region refuses new SQL servers (student subscriptions: SqlServerRegionDoesNotAllowProvisioning). null = same as location."
  type        = string
  default     = null
}
