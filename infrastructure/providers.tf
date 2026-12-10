terraform {
  required_version = ">= 1.6.0"

  required_providers {
    azurerm = {
      source = "hashicorp/azurerm"
      # Arguments in this module were checked against the azurerm 4.55.0 schema.
      version = "~> 4.55"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  # State stays LOCAL for the hackathon (one operator: Member 1).
  # terraform.tfstate contains secrets (e.g. the function host storage key) and
  # is excluded by .gitignore. Production: remote state in a locked Azure Storage
  # backend with state encryption and RBAC.
}

provider "azurerm" {
  subscription_id = var.subscription_id

  # Student subscriptions sometimes cannot register every provider in the
  # azurerm "legacy" default list. Register only what this module needs.
  resource_provider_registrations = "none"
  resource_providers_to_register = [
    "Microsoft.Storage",
    "Microsoft.EventGrid",
    "Microsoft.ServiceBus",
    "Microsoft.Web",
    "Microsoft.Insights",
    "Microsoft.OperationalInsights",
    "Microsoft.ManagedIdentity",
    "Microsoft.Databricks",
    "Microsoft.Synapse",
    "Microsoft.Sql",
  ]

  features {
    resource_group {
      # Lets `terraform destroy` remove the RG even if someone created extra
      # resources in it by hand during the hackathon (cleanup must be reliable).
      prevent_deletion_if_contains_resources = false
    }
  }
}
