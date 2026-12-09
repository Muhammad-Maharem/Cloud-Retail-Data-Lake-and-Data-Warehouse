output "data_lake_dfs_endpoint" {
  description = "ADLS Gen2 endpoint the Fabric notebook writes to (abfss://<zone>@<account>.dfs.core.windows.net)."
  value       = azurerm_storage_account.lake.primary_dfs_endpoint
}

output "zones" {
  value = [for z in azurerm_storage_container.zone : z.name]
}

output "fabric_capacity_id" {
  description = "Assign this capacity to the Fabric workspace toy-store-project."
  value       = azurerm_fabric_capacity.main.id
}
