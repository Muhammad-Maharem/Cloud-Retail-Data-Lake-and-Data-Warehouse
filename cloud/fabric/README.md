# Fabric workspace items in Git

`items/` holds the definitions of everything in the `toy-store-project` Fabric workspace
(notebooks, the pipeline, lakehouses, the warehouse, Eventstream, Eventhouse, the report and
the semantic model), exported with the [Fabric CLI](https://microsoft.github.io/fabric-cli/).

## Why the CLI and not Fabric's Git integration

Fabric can sync a workspace to Git by itself, but on the DEPI tenant both ways are closed:

- **GitHub** is greyed out under *Workspace settings → Git integration*, because the tenant
  setting that allows GitHub sync is off.
- **Azure DevOps** is allowed, but the workspace capacity (`adelcap`) is in Spain Central and
  Azure DevOps has no Spain region, so Fabric refuses the connection as cross-region. Allowing
  cross-region Git is also a tenant setting.

Only the tenant admin can change either. The Fabric CLI needs nothing beyond our own workspace
access, so the export runs from a laptop and the files go through the normal pull request flow.

## Update the exported items

1. Resume the capacity `adelcap` in the Azure portal (exporting needs it running).
2. From the repo root in PowerShell:

   ```powershell
   powershell -ExecutionPolicy Bypass -File .\cloud\fabric\export_items.ps1
   ```

   The first run installs `ms-fabric-cli` and opens a browser to sign in.
3. Commit the changes on a branch and open a pull request.
4. Pause the capacity again.

## What CI checks

The *Cloud definitions* job runs `validate_items.py` on every pull request: each item folder must
have a `.platform` file that matches its name and type, every JSON file must parse, and no file
may contain a path on someone's own computer. The same job already fails if anything that looks
like a key is committed.
