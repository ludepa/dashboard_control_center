## Requirements

1. Databricks CLI version 0.218.0 or above. To check your installed version of the Databricks CLI, run the command databricks -v. To install the Databricks CLI, [Click Here](https://docs.databricks.com/aws/en/dev-tools/cli/install)
2. A databricks workspace
3. An existing catalog and schema
4. An existing warehouse

## How to install bundle

1. to send the code to the remote workspace and setup variabes, run: ```databricks bundle deploy -t DEV -p YOUR_PROFILE --var="catalog=YOUR_CATALOG" --var="schema=YOUR_SCHEMA"  --var="warehouse_id=YOUR_WAREHOUSE_ID"```
2. to trigger job run: ```databricks bundle run governance_refresh -t dev -p vm``` 
