variable "subscription_id" {
  description = "Azure subscription to create the resources in (Azure for Students in our case)."
  type        = string
}

variable "location" {
  description = "Azure region. We used Spain Central, where the student subscription allows a Fabric capacity."
  type        = string
  default     = "spaincentral"
}

variable "resource_group_name" {
  description = "Resource group that holds everything below."
  type        = string
  default     = "adelmohamedrg"
}

variable "storage_account_name" {
  description = "ADLS Gen2 account: 3-24 lowercase letters and digits, unique in Azure."
  type        = string
  default     = "adelstorge10rg"
}

variable "fabric_capacity_name" {
  description = "Fabric capacity name: lowercase letters and digits."
  type        = string
  default     = "adelcap"
}

variable "fabric_sku" {
  description = "Fabric capacity size. F2 is the smallest paid size and bills by the hour, so pause it after use."
  type        = string
  default     = "F2"
}

variable "fabric_admins" {
  description = "Capacity admins: user principal names (e.g. name@uni.edu.eg) or service principal object ids."
  type        = list(string)
}

variable "monthly_budget_usd" {
  description = "Monthly budget for the resource group; an e-mail goes out at 50%, 80% and 100%."
  type        = number
  default     = 30
}

variable "budget_emails" {
  description = "Who gets the budget e-mails."
  type        = list(string)
}

variable "budget_start_date" {
  description = "First day of the budget period (RFC3339). Must be the first of the current or a future month on initial creation."
  type        = string
  default     = "2026-12-01T00:00:00Z"
}

variable "storage_blob_data_contributor_principal_ids" {
  description = "Entra object IDs (users or service principals) granted Storage Blob Data Contributor on the data lake."
  type        = list(string)
  default     = []
}

variable "tags" {
  description = "Tags on every resource."
  type        = map(string)
  default     = { project = "toystore-data-platform", program = "depi-data-engineering" }
}
