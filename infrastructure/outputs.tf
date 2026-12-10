# Everything here is NON-SECRET and safe to paste into docs/interfaces.md.
#   terraform output -json shared_config > ../docs/shared_config.json

output "shared_config" {
  description = "Shared, non-secret configuration for Members 2, 3 and 4."
  value = {
    subscription_id   = data.azurerm_client_config.current.subscription_id
    tenant_id         = data.azurerm_client_config.current.tenant_id
    resource_group    = azurerm_resource_group.main.name
    location          = azurerm_resource_group.main.location
    processing_engine = var.processing_engine
    function_plan     = var.function_plan

    lake_account_name  = azurerm_storage_account.lake.name
    lake_dfs_endpoint  = azurerm_storage_account.lake.primary_dfs_endpoint
    lake_blob_endpoint = azurerm_storage_account.lake.primary_blob_endpoint
    lake_containers    = local.lake_containers
    abfss_paths = {
      for c in local.lake_containers :
      c => "abfss://${c}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/"
    }
    bronze_retention_days = var.bronze_retention_days

    servicebus_namespace_fqdn                = local.servicebus_fqdn
    servicebus_queue                         = azurerm_servicebus_queue.ingest.name
    servicebus_dlq_path                      = "${azurerm_servicebus_queue.ingest.name}/$DeadLetterQueue"
    servicebus_max_delivery                  = var.servicebus_max_delivery_count
    servicebus_connection_app_setting_prefix = "ServiceBusConnection"

    eventgrid_system_topic = azurerm_eventgrid_system_topic.lake.name
    eventgrid_subscription = azurerm_eventgrid_system_topic_event_subscription.bronze_to_queue.name

    function_app_name              = local.function_app_name
    function_app_hostname          = local.function_app_hostname
    function_identity_client_id    = azurerm_user_assigned_identity.func.client_id
    function_identity_principal_id = azurerm_user_assigned_identity.func.principal_id

    app_insights_name       = azurerm_application_insights.main.name
    log_analytics_workspace = azurerm_log_analytics_workspace.main.name

    databricks_workspace_url       = one(azurerm_databricks_workspace.main[*].workspace_url)
    databricks_access_connector_id = one(azurerm_databricks_access_connector.main[*].id)

    synapse_workspace               = one(azurerm_synapse_workspace.main[*].name)
    synapse_serverless_sql_endpoint = one([for w in azurerm_synapse_workspace.main : w.connectivity_endpoints["sqlOnDemand"]])
  }
}

output "portal_links" {
  description = "Handy links for the demo."
  value = {
    resource_group = "https://portal.azure.com/#@${data.azurerm_client_config.current.tenant_id}/resource${azurerm_resource_group.main.id}"
    queue          = "https://portal.azure.com/#@${data.azurerm_client_config.current.tenant_id}/resource${azurerm_servicebus_queue.ingest.id}"
    lake           = "https://portal.azure.com/#@${data.azurerm_client_config.current.tenant_id}/resource${azurerm_storage_account.lake.id}"
  }
}

output "synapse_sql_admin_password" {
  description = "Break-glass only; we use Entra ID logins. `terraform output -raw synapse_sql_admin_password`"
  value       = one(random_password.synapse_sql_admin[*].result)
  sensitive   = true
}
