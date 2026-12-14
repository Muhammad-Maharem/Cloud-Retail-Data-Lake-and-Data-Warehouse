# Infrastructure for the cloud build, as code. It describes what we first created by hand in the
# Azure portal: a resource group, an ADLS Gen2 data lake with the three zones the notebook
# nb_03_adls_zones writes to, a Fabric capacity, and a budget alert so the capacity cannot run up
# a surprise bill. CI only runs `terraform validate`; nothing here is applied automatically.

resource "azurerm_resource_group" "main" {
  name     = var.resource_group_name
  location = var.location
  tags     = var.tags
}

# ---------- ADLS Gen2 data lake ----------
resource "azurerm_storage_account" "lake" {
  name                            = var.storage_account_name
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true # hierarchical namespace = ADLS Gen2
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  default_to_oauth_authentication = true
  shared_access_key_enabled       = false
  tags                            = var.tags
}

resource "azurerm_role_assignment" "lake_blob_contributor" {
  for_each             = toset(var.storage_blob_data_contributor_principal_ids)
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = each.value
}

# raw: the CSVs as they arrived · processed: cleaned Parquet · curated: the star schema
resource "azurerm_storage_container" "zone" {
  for_each              = toset(["raw", "processed", "curated"])
  name                  = each.key
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# ---------- Microsoft Fabric capacity ----------
resource "azurerm_fabric_capacity" "main" {
  name                   = var.fabric_capacity_name
  resource_group_name    = azurerm_resource_group.main.name
  location               = azurerm_resource_group.main.location
  administration_members = var.fabric_admins

  sku {
    name = var.fabric_sku
    tier = "Fabric"
  }

  tags = var.tags
}

# ---------- cost guard ----------
resource "azurerm_consumption_budget_resource_group" "monthly" {
  name              = "budget-${var.resource_group_name}"
  resource_group_id = azurerm_resource_group.main.id
  amount            = var.monthly_budget_usd
  time_grain        = "Monthly"

  time_period {
    start_date = var.budget_start_date
  }

  lifecycle {
    ignore_changes = [time_period[0].start_date]
  }

  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      enabled        = true
      threshold      = notification.value
      operator       = "GreaterThanOrEqualTo"
      threshold_type = "Actual"
      contact_emails = var.budget_emails
    }
  }
}
