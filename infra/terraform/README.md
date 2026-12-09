# Infrastructure as code (Terraform)

What we first created by hand in the Azure portal for the cloud build, written as code:

| Resource | What for |
|---|---|
| Resource group `rg-toystore-depi` | holds everything below |
| Storage account `adelstorge10rg` (ADLS Gen2, hierarchical namespace) | the data lake |
| Containers `raw`, `processed`, `curated` | the three zones `nb_03_adls_zones` writes to |
| Fabric capacity `adelcap` (F2) | runs the Fabric workspace `toy-store-project` |
| Monthly budget with e-mails at 50 / 80 / 100 % | so a capacity left running can't surprise us |

CI checks the code on every push (`terraform fmt -check` and `terraform validate`). Nothing is applied automatically.

## Use it

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # fill in subscription id, admins, e-mails
az login
terraform init
terraform plan        # shows what would be created, changes nothing
terraform apply       # creates it; the F2 capacity bills by the hour
```

The resources from the project already exist, so to manage them with Terraform instead of creating new ones, import them first, for example:

```bash
terraform import azurerm_fabric_capacity.main /subscriptions/<sub>/resourceGroups/<rg>/providers/Microsoft.Fabric/capacities/adelcap
```

Pause the capacity when you're not using it (Azure portal → the capacity → Pause). Terraform has no pause switch; `terraform destroy` removes everything.
